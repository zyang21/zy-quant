from __future__ import annotations

import json
import shutil
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import pytest

from zy_quant.backtest.engine import BacktestEngine
from zy_quant.config import AlpacaDataConfig, AppSettings, CashSweepConfig
from zy_quant.gateway.alpaca_adapter import AlpacaMarketDataAdapter, build_causal_partial_1d_bar
from zy_quant.gateway.base import MarketDataAdapter
from zy_quant.intel.market_hours import ET_TZ, add_trading_days, daily_bar_session_date
from zy_quant.models import (
    Bar,
    BrokerOrderUpdate,
    OpenPosition,
    OrderSide,
    OrderStatus,
    PipelinePhase,
    PositionPlan,
    QuoteSnapshot,
    SetupType,
)
from zy_quant.risk.mandate_gate import (
    MandateRiskGate,
    compute_portfolio_heat,
    evaluate_pure_portfolio_risk,
    is_treasury_sweep_position,
    is_treasury_sweep_symbol,
)
from zy_quant.runtime.daemon import TradingDaemon
from zy_quant.services.analytics import PortfolioAnalyticsService
from zy_quant.storage.bar_cache import HistoricalBarCache
from zy_quant.storage.state_store import StateStore


class _SweepMockMarketData(MarketDataAdapter):
    def __init__(
        self,
        bars_1d: Dict[str, List[Bar]],
        bars_15m: Dict[str, List[Bar]] | None = None,
    ) -> None:
        self.bars_1d = bars_1d
        self.bars_15m = bars_15m or {}

    def has_credentials(self) -> bool:
        return True

    def _synth_15m(self, symbol: str) -> List[Bar]:
        if symbol in self.bars_15m:
            return list(self.bars_15m[symbol])
        d_list = self.bars_1d.get(symbol, [])
        if not d_list:
            return []
        last_b = d_list[-1]
        bd = daily_bar_session_date(last_b.timestamp)
        ts_15 = datetime(bd.year, bd.month, bd.day, 15, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
        return [Bar(symbol, ts_15, last_b.open, last_b.high, last_b.low, last_b.close, last_b.volume)]

    def get_bars_batch(
        self, symbols: List[str], timeframe: str = "1d", days: int = 300, **_: Any
    ) -> Dict[str, List[Bar]]:
        if timeframe == "1d":
            return {s: list(self.bars_1d.get(s, [])) for s in symbols}
        return {s: self._synth_15m(s) for s in symbols}

    def get_bars(self, symbol: str, timeframe: str = "1d", days: int = 300) -> List[Bar]:
        if timeframe == "1d":
            return list(self.bars_1d.get(symbol, []))
        return self._synth_15m(symbol)

    def get_quote(self, symbol: str) -> QuoteSnapshot | None:
        sym_u = symbol.strip().upper()
        if sym_u in ("SGOV", "BIL"):
            px = 100.30 if sym_u == "SGOV" else 91.58
            return QuoteSnapshot(
                sym_u,
                px,
                round(px - 0.01, 2),
                round(px + 0.01, 2),
                900_000_000.0,
                datetime.now(timezone.utc),
            )
        blist = self.bars_1d.get(sym_u, [])
        if not blist:
            return None
        px = blist[-1].close
        return QuoteSnapshot(
            sym_u,
            px,
            round(px - 0.02, 2),
            round(px + 0.02, 2),
            round(px * blist[-1].volume, 2),
            blist[-1].timestamp,
        )

    def get_capital_flow(self, symbol: str) -> None:
        return None

    def get_vix_level(self) -> float:
        return 15.0


def _make_universe_bars(
    end_session_d: date, num_days: int = 270, bear_mode: bool = False
) -> Dict[str, List[Bar]]:
    out: Dict[str, List[Bar]] = {
        "QQQ": [],
        "SPY": [],
        "NVDA": [],
        "MSFT": [],
        "AAPL": [],
        "AMD": [],
        "META": [],
        "SGOV": [],
    }
    dates = [add_trading_days(end_session_d, -(num_days - 1 - i)) for i in range(num_days)]
    for i, d in enumerate(dates):
        ts = datetime(d.year, d.month, d.day, 5, 0, tzinfo=timezone.utc)
        sgov_px = round(100.00 + i * 0.016, 4)
        out["SGOV"].append(
            Bar("SGOV", ts, sgov_px - 0.01, sgov_px + 0.01, sgov_px - 0.01, sgov_px, 8_000_000.0)
        )
        if bear_mode:
            q_px = 500.0 - i * 0.45
            s_px = 560.0 - i * 0.40
            n_px = 180.0 - i * 0.25
            m_px = 440.0 - i * 0.35
            out["QQQ"].append(Bar("QQQ", ts, q_px + 1.5, q_px + 2.0, q_px - 2.0, q_px, 45_000_000.0))
            out["SPY"].append(Bar("SPY", ts, s_px + 1.2, s_px + 1.8, s_px - 1.8, s_px, 50_000_000.0))
            out["NVDA"].append(Bar("NVDA", ts, n_px + 1.0, n_px + 1.5, n_px - 1.5, n_px, 35_000_000.0))
            out["MSFT"].append(Bar("MSFT", ts, m_px + 1.2, m_px + 1.8, m_px - 1.8, m_px, 25_000_000.0))
            for peer_sym, base_p in [("AAPL", 240.0), ("AMD", 170.0), ("META", 520.0)]:
                p_px = base_p - i * 0.30
                out[peer_sym].append(Bar(peer_sym, ts, p_px + 1.0, p_px + 1.5, p_px - 1.5, p_px, 20_000_000.0))
        else:
            q_px = 420.0 + i * 0.30
            s_px = 500.0 + i * 0.25
            m_px = 380.0 + i * 0.45
            if i < num_days - 21:
                n_px = 90.0 + i * 0.28
                n_hi, n_lo, n_op, n_vol = n_px + 2.8, n_px - 2.6, n_px - 0.5, 30_000_000.0
            elif i < num_days - 6:
                n_px = 162.0 + (i - (num_days - 21)) * 0.25
                n_hi, n_lo, n_op, n_vol = n_px + 3.2, n_px - 3.0, n_px - 0.4, 28_000_000.0
            elif i < num_days - 1:
                n_px = 166.0 + ((i % 2) * 0.3)
                n_hi, n_lo, n_op, n_vol = n_px + 1.0, n_px - 1.0, n_px - 0.2, 22_000_000.0
            else:
                n_px = 171.5
                n_hi, n_lo, n_op, n_vol = 172.0, 166.5, 167.0, 68_000_000.0
            out["QQQ"].append(Bar("QQQ", ts, q_px - 1.2, q_px + 1.8, q_px - 1.8, q_px, 40_000_000.0))
            out["SPY"].append(Bar("SPY", ts, s_px - 1.0, s_px + 1.5, s_px - 1.5, s_px, 50_000_000.0))
            out["NVDA"].append(Bar("NVDA", ts, n_op, n_hi, n_lo, n_px, n_vol))
            out["MSFT"].append(Bar("MSFT", ts, m_px - 2.0, m_px + 2.8, m_px - 2.6, m_px, 25_000_000.0))
            for peer_sym, base_p in [("AAPL", 190.0), ("AMD", 120.0), ("META", 420.0)]:
                p_px = base_p + i * 0.25
                out[peer_sym].append(Bar(peer_sym, ts, p_px - 1.0, p_px + 1.5, p_px - 1.5, p_px, 20_000_000.0))
    return out


def test_r1_and_r2_cash_sweep_config_and_slot_heat_gtc_isolation(tmp_path: Path) -> None:
    settings = AppSettings.load()
    cs_cfg = settings.strategy_cfg.cash_sweep
    assert isinstance(cs_cfg, CashSweepConfig)
    assert cs_cfg.enabled is True
    assert cs_cfg.symbol == "SGOV"
    assert cs_cfg.min_sweep_cash_usd == 500.0
    assert cs_cfg.reserve_buffer_pct == 0.02
    assert cs_cfg.require_settled_or_margin is True
    assert cs_cfg.fallback_annual_yield_pct == 0.036
    assert cs_cfg.after_tax_yield_haircut == 0.90
    assert cs_cfg.spread_per_share_usd == 0.01

    # Override via strategy.yaml copy in tmp_path
    cfg_dir = tmp_path / "config"
    shutil.copytree(settings.root_dir / "config", cfg_dir)
    strat_p = cfg_dir / "strategy.yaml"
    strat_txt = strat_p.read_text(encoding="utf-8").replace('symbol: "SGOV"', 'symbol: "BIL"').replace("min_sweep_cash_usd: 500.0", "min_sweep_cash_usd: 750.0")
    strat_p.write_text(strat_txt, encoding="utf-8")
    custom_settings = AppSettings.load(tmp_path)
    assert custom_settings.strategy_cfg.cash_sweep.symbol == "BIL"
    assert custom_settings.strategy_cfg.cash_sweep.min_sweep_cash_usd == 750.0

    # Verify R2: SGOV is excluded from slots, heat, sector concentration, correlation, and GTC STOP orders!
    assert is_treasury_sweep_symbol("SGOV") is True
    assert is_treasury_sweep_symbol("BIL") is True
    assert is_treasury_sweep_symbol("NVDA") is False

    now_utc = datetime(2026, 12, 18, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    sgov_pos = OpenPosition(
        symbol="SGOV",
        sector="Treasury_ETF",
        shares=25.0,
        initial_shares=25.0,
        entry_price=100.30,
        entry_time=now_utc - timedelta(days=3),
        initial_stop=0.0,
        current_stop=0.0,
        highest_price=100.35,
        risk_per_share=0.01,
        stop_order_type="TREASURY_SWEEP",
        broker_stop_order_id="SWEEP-NO-STOP",
        setup="TREASURY_SWEEP",
        metadata={"last_mark_price": 100.32},
    )
    assert is_treasury_sweep_position(sgov_pos) is True

    heat = compute_portfolio_heat({"SGOV": sgov_pos}, [], account_equity_usd=3000.0)
    assert heat.principal_heat_usd == 0.0
    assert heat.open_drawdown_heat_usd == 0.0

    # Even on a 1-slot tier (`tier_1k`), an open SGOV sweep position adds 0 occupied equity slots!
    tier_1k = settings.tiers_cfg.get_active("tier_1k")
    eq_plan = PositionPlan(
        "NVDA", "Semiconductors", 4.0, 150.0, 150.10, 140.0, 10.0, 40.0, 600.0, 0.05, 2.5, 2.0, SetupType.VCP_PIVOT_BREAKOUT
    )
    dec = evaluate_pure_portfolio_risk(
        plan=eq_plan,
        tier=tier_1k,
        account_equity_usd=3000.0,
        open_positions={"SGOV": sgov_pos},
        account_mode="MARGIN",
        enforce_swing_heat=True,
    )
    assert dec.allowed is True

    # Verify GTC healer, fractional stop monitor, and PortfolioAnalyticsService treat SGOV as 100% healthy with 0 GTC stops
    st = StateStore(tmp_path / "r2_iso.db")
    st.upsert_position(sgov_pos)
    d = TradingDaemon(settings, store=st, market_data=_SweepMockMarketData(_make_universe_bars(date(2026, 12, 18))))
    stop_calls: List[str] = []
    d._place_stop_order = lambda sym, sh, px, oid=None: stop_calls.append(sym) or "BAD-STOP"  # type: ignore[method-assign]

    assert d.swing_pipeline.heal_overnight_gtc_stops(now_utc) == []
    assert d.swing_pipeline.execute_fractional_client_stops(now_utc) == []
    assert stop_calls == []

    # Also verify broker fill callback on SGOV BUY never places a server-side GTC stop
    st.record_order_intent(
        "SWEEP-BUY-SGOV-20261218",
        "SGOV",
        OrderSide.BUY,
        5.0,
        100.31,
        "Idle cash sweep",
        plan_meta={"symbol": "SGOV", "sector": "Treasury_ETF", "setup": "TREASURY_SWEEP"},
        created_at=now_utc,
    )
    d.on_broker_order_update(
        BrokerOrderUpdate("BRK-SGOV-1", "SGOV", OrderSide.BUY, "LIMIT", OrderStatus.FILLED, "FILLED", 5.0, 100.30, 5.0, 100.30, remark="SWEEP-BUY-SGOV-20261218")
    )
    assert stop_calls == []
    assert st.get_positions()["SGOV"].shares == 30.0
    assert st.get_positions()["SGOV"].stop_order_type == "TREASURY_SWEEP"

    snap = PortfolioAnalyticsService(settings, st).build_live_portfolio_snapshot()
    sgov_row = [p for p in snap["positions"] if p["symbol"] == "SGOV"][0]
    assert sgov_row["gtc_stop_healthy"] is True


def test_r3_r4_r5_r6_eod_pre_buy_liquidation_residual_sweep_and_zero_pdt_churn(tmp_path: Path) -> None:
    root_settings = AppSettings.load()
    cfg_dir = tmp_path / "config"
    shutil.copytree(root_settings.root_dir / "config", cfg_dir)
    (cfg_dir / "settings.local.json").write_text(
        json.dumps({"trd_env": "SIMULATE", "broker_provider": "paper_local", "account_mode": "MARGIN", "account_tier": "tier_3k"}),
        encoding="utf-8",
    )
    settings = AppSettings.load(tmp_path)

    session_d = date(2026, 12, 18)
    eod_utc = datetime(2026, 12, 18, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    prior_day_utc = datetime(2026, 12, 16, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)

    # 1. R5: In RED defensive regime with $3,000 idle cash, EOD_DECISION_WINDOW sweeps whole shares of SGOV (leaving >= 2% reserve)
    bear_bars = _make_universe_bars(session_d, bear_mode=True)
    st_red = StateStore(tmp_path / "red_sweep.db")
    d_red = TradingDaemon(settings, store=st_red, market_data=_SweepMockMarketData(bear_bars))
    res_red = d_red.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_utc)
    assert res_red["regime"] == "RED"
    assert any("SGOV SWEEP BUY" in e for e in res_red["entries"])
    pos_red = st_red.get_positions()
    assert "SGOV" in pos_red
    assert pos_red["SGOV"].shares == 29.0  # $3,000 * 98% = $2,940 -> floor($2,940 / $100.33) = 29 shares!
    assert pos_red["SGOV"].stop_order_type == "TREASURY_SWEEP"
    assert pos_red["SGOV"].broker_stop_order_id == "SWEEP-NO-STOP"

    # 2. R6: Same-day T+0 SGOV lot bought today (`2026-12-18`) is NEVER liquidated on the same trading day!
    bull_bars = _make_universe_bars(session_d, bear_mode=False)
    st_t0 = StateStore(tmp_path / "t0_block.db")
    st_t0.adjust_virtual_cash("tier_3k", -2900.0, 3000.0, trade_date_et_iso="2026-12-18")  # Only $100 uninvested cash left
    st_t0.upsert_position(
        OpenPosition(
            symbol="SGOV",
            sector="Treasury_ETF",
            shares=28.0,
            initial_shares=28.0,
            entry_price=100.30,
            entry_time=eod_utc - timedelta(hours=2),  # Bought TODAY (`2026-12-18`)!
            initial_stop=0.0,
            current_stop=0.0,
            highest_price=100.30,
            risk_per_share=0.01,
            stop_order_type="TREASURY_SWEEP",
            broker_stop_order_id="SWEEP-NO-STOP",
            setup="TREASURY_SWEEP",
            metadata={"last_mark_price": 100.30, "last_sweep_buy_date": "2026-12-18"},
        )
    )
    d_t0 = TradingDaemon(settings, store=st_t0, market_data=_SweepMockMarketData(bull_bars))
    res_t0 = d_t0.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_utc)
    assert res_t0["exits"] == []  # T+0 SGOV was NOT liquidated today!
    assert st_t0.get_positions()["SGOV"].shares == 28.0
    assert d_t0.risk_gate.count_rolling_5td_day_trades(eod_utc) == 0

    # 3. R3, R4, R6: T+2 held SGOV (`2026-12-16`) on MARGIN (`equity >= $2,000`) IS liquidated pre-buy to fund NVDA swing BUY,
    #    consumes 0 PDT day trades, and does NOT re-buy SGOV on the same day (`sweep_sold_today == True`)!
    st_t1 = StateStore(tmp_path / "t1_liq.db")
    st_t1.adjust_virtual_cash("tier_3k", -2808.40, 3000.0, trade_date_et_iso="2026-12-16")  # $191.60 raw cash + 28 sh SGOV (~$2,808.40) = $3,000 equity
    st_t1.upsert_position(
        OpenPosition(
            symbol="SGOV",
            sector="Treasury_ETF",
            shares=28.0,
            initial_shares=28.0,
            entry_price=100.30,
            entry_time=prior_day_utc,  # Held since 2026-12-16 (`>= T+1`)!
            initial_stop=0.0,
            current_stop=0.0,
            highest_price=100.30,
            risk_per_share=0.01,
            stop_order_type="TREASURY_SWEEP",
            broker_stop_order_id="SWEEP-NO-STOP",
            setup="TREASURY_SWEEP",
            metadata={"last_mark_price": 100.30, "last_sweep_buy_date": "2026-12-16"},
        )
    )
    d_t1 = TradingDaemon(settings, store=st_t1, market_data=_SweepMockMarketData(bull_bars))
    res_t1 = d_t1.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_utc)
    assert any("SGOV SELL" in ex and "TREASURY_SWEEP_LIQUIDATION" in ex for ex in res_t1["exits"])
    assert any("NVDA" in en for en in res_t1["entries"])
    # Because SGOV was sold today to fund NVDA, SGOV must NOT be re-bought on the same day (`R6`)!
    assert not any("SGOV SWEEP BUY" in en for en in res_t1["entries"])
    assert "NVDA" in st_t1.get_positions()
    assert st_t1.get_positions()["SGOV"].shares < 28.0
    # Selling >= T+1 SGOV + buying NVDA today incurs 0 FINRA PDT day trades!
    assert d_t1.risk_gate.count_rolling_5td_day_trades(eod_utc) == 0


def test_r7_backtest_engine_run_swing_treasury_carry_and_poison_bar_causality(tmp_path: Path) -> None:
    root_settings = AppSettings.load()
    cfg_dir_on = tmp_path / "cfg_on"
    cfg_dir_off = tmp_path / "cfg_off"
    shutil.copytree(root_settings.root_dir / "config", cfg_dir_on)
    shutil.copytree(root_settings.root_dir / "config", cfg_dir_off)
    strat_off = cfg_dir_off / "strategy.yaml"
    strat_off.write_text(
        strat_off.read_text(encoding="utf-8").replace("cash_sweep:\n  enabled: true", "cash_sweep:\n  enabled: false"),
        encoding="utf-8",
    )
    settings_on = AppSettings.load(cfg_dir_on.parent) if False else AppSettings.load()
    # Load isolated settings with cash_sweep enabled vs disabled
    (tmp_path / "on").mkdir()
    (tmp_path / "off").mkdir()
    shutil.copytree(cfg_dir_on, tmp_path / "on" / "config")
    shutil.copytree(cfg_dir_off, tmp_path / "off" / "config")
    s_on = AppSettings.load(tmp_path / "on")
    s_off = AppSettings.load(tmp_path / "off")
    assert s_on.strategy_cfg.cash_sweep.enabled is True
    assert s_off.strategy_cfg.cash_sweep.enabled is False

    end_d = date(2026, 12, 18)
    bear_bars = _make_universe_bars(end_d, num_days=280, bear_mode=True)

    # 1. In a 60-day RED bear market, `run_swing` with cash_sweep enabled earns positive Treasury carry (> $0),
    #    whereas cash_sweep disabled earns $0.00!
    bt_on = BacktestEngine(s_on, _SweepMockMarketData(bear_bars)).run_swing(
        tier_key="tier_25k", symbols=["NVDA", "MSFT"], days=60, clock_mode="1d"
    )
    bt_off = BacktestEngine(s_off, _SweepMockMarketData(bear_bars)).run_swing(
        tier_key="tier_25k", symbols=["NVDA", "MSFT"], days=60, clock_mode="1d"
    )
    assert bt_on.rest_bars == 60
    assert bt_off.final_equity_usd == 25000.0
    assert bt_on.sweep_carry_usd > 100.0
    assert bt_on.final_equity_usd > bt_off.final_equity_usd + 100.0

    # 2. Mandatory G1 Poison-Bar Causality Test on `BacktestEngine.run_swing(clock_mode="hybrid_1545")` with SGOV bars:
    #    Mutating `end_d`'s 16:00 ET `1d` close (and >= 15:45 ET `15m` bars) of QQQ, NVDA, and SGOV to $0.01
    #    MUST produce 100.0000% identical trades, sweep_carry_usd, and final_equity_usd!
    bull_1d = _make_universe_bars(end_d, num_days=270, bear_mode=False)
    bars_15m_clean: Dict[str, List[Bar]] = {}
    bars_15m_poison: Dict[str, List[Bar]] = {}
    bars_1d_poison: Dict[str, List[Bar]] = {}

    for sym, d_list in bull_1d.items():
        bars_1d_poison[sym] = [
            Bar(sym, b.timestamp, b.open, b.high, 0.01, 0.01, 999_999_999.0)
            if daily_bar_session_date(b.timestamp) == end_d
            else b
            for b in d_list
        ]
        m15_c: List[Bar] = []
        m15_p: List[Bar] = []
        for b in d_list[-15:]:
            bd = daily_bar_session_date(b.timestamp)
            for slot_idx in range(26):
                tot_m = 9 * 60 + 30 + slot_idx * 15
                ts_15 = datetime(bd.year, bd.month, bd.day, tot_m // 60, tot_m % 60, tzinfo=ET_TZ).astimezone(timezone.utc)
                bar_15 = Bar(sym, ts_15, b.open, b.high, b.low, b.close, max(1000.0, b.volume / 26.0))
                m15_c.append(bar_15)
                if bd == end_d and tot_m >= (15 * 60 + 45):
                    m15_p.append(Bar(sym, ts_15, b.open, b.high, 0.01, 0.01, 999_999_999.0))
                else:
                    m15_p.append(bar_15)
        bars_15m_clean[sym] = m15_c
        bars_15m_poison[sym] = m15_p

    hyb_clean = BacktestEngine(s_on, _SweepMockMarketData(bull_1d, bars_15m_clean)).run_swing(
        tier_key="tier_25k", symbols=["NVDA", "MSFT"], days=12, clock_mode="hybrid_1545"
    )
    hyb_poison = BacktestEngine(s_on, _SweepMockMarketData(bars_1d_poison, bars_15m_poison)).run_swing(
        tier_key="tier_25k", symbols=["NVDA", "MSFT"], days=12, clock_mode="hybrid_1545"
    )
    assert hyb_clean.sweep_carry_usd > 0.0
    assert hyb_clean.trades == hyb_poison.trades
    assert hyb_clean.sweep_carry_usd == hyb_poison.sweep_carry_usd
    assert hyb_clean.final_equity_usd == hyb_poison.final_equity_usd

    # 3. Missed-Day Recovery Test: if Day T (`2026-12-17`) was missed while MSFT spiked to $540.00 (> Day T+1 high $503.85),
    #    running EOD_DECISION_WINDOW on Day T+1 (`2026-12-18`) backfills `highest_price=540.0` and `days_held=2`!
    miss_bars = _make_universe_bars(end_d, num_days=270, bear_mode=False)
    # Inject a $540.00 spike on Day T-1 (`2026-12-17`, index -2) for MSFT
    b_t_minus_1 = miss_bars["MSFT"][-2]
    miss_bars["MSFT"][-2] = Bar(
        "MSFT", b_t_minus_1.timestamp, b_t_minus_1.open, 540.00, b_t_minus_1.low, b_t_minus_1.close, b_t_minus_1.volume
    )
    st_miss = StateStore(tmp_path / "missed_day.db")
    ent_dec16 = datetime(2026, 12, 16, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    st_miss.upsert_position(
        OpenPosition(
            symbol="MSFT",
            sector="Technology",
            shares=2.0,
            initial_shares=2.0,
            entry_price=480.0,
            entry_time=ent_dec16,
            initial_stop=465.0,
            current_stop=465.0,
            highest_price=480.0,
            risk_per_share=15.0,
            days_held=0,  # Missed 2026-12-17 completely!
            stop_order_type="GTC_STOP",
            broker_stop_order_id="SIM-GTC-STOP-MSFT-2",
        )
    )
    d_miss = TradingDaemon(s_on, store=st_miss, market_data=_SweepMockMarketData(miss_bars))
    eod_dec18 = datetime(2026, 12, 18, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    d_miss.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_dec18)
    msft_recovered = st_miss.get_positions()["MSFT"]
    assert msft_recovered.highest_price == 540.0
    assert msft_recovered.days_held == 2
    assert msft_recovered.breakeven_armed is True
    assert msft_recovered.current_stop > 480.0

