from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import date, datetime, time as dt_time, timedelta, timezone
from typing import Any, Collection, Dict, List, Optional

from zy_quant.config import AppSettings, UniverseSecurity
from zy_quant.fees import FeeModelProtocol, build_fee_model_for_provider
from zy_quant.gateway.alpaca_adapter import build_causal_partial_1d_bar
from zy_quant.gateway.base import MarketDataAdapter
from zy_quant.intel.earnings_calendar import HistoricalEarningsStore
from zy_quant.intel.market_hours import (
    ET_TZ,
    add_trading_days,
    count_trading_days_between,
    daily_bar_session_date,
    session_close_time,
)
from zy_quant.intel.universe_manager import PointInTimeUniverseFilter
from zy_quant.intel.watchlist_scorer import SwingWatchlistScorer
from zy_quant.models import Bar, EarningsEvent, OpenPosition, OrderSide, RegimeLight, SetupType
from zy_quant.risk.mandate_gate import (
    evaluate_pure_portfolio_risk,
    is_treasury_sweep_symbol,
)
from zy_quant.strategy.adaptive import compute_daily_efficiency_atr_mult
from zy_quant.strategy.exit_models import ScientificExitAndSizingEngine
from zy_quant.strategy.indicators import compute_wilder_atr_series
from zy_quant.strategy.signals_swing import (
    DailySwingSignalEngine,
    build_strictly_causal_daily_series,
)


@dataclass
class BacktestResult:
    tier_key: str
    tier_label: str
    initial_equity_usd: float
    final_equity_usd: float
    net_return_pct: float
    gross_pnl_usd: float
    total_fees_usd: float
    net_pnl_usd: float
    fee_drag_of_gross_pct: float
    total_closed_trades: int
    win_rate_pct: float
    avg_r_multiple: float
    profit_factor: float
    max_drawdown_pct: float
    green_bars: int
    rest_bars: int
    period_start: str = ""
    period_end: str = ""
    clock_mode: str = "1d"
    data_source: str = "ALPACA_MARKET_DATA"
    is_synthetic_data: bool = False
    data_warnings: List[str] = field(default_factory=list)
    equity_curve: List[Dict[str, Any]] = field(default_factory=list)
    trades: List[Dict[str, Any]] = field(default_factory=list)
    sweep_carry_usd: float = 0.0
    daily_equity_exact: List[float] = field(default_factory=list)
    daily_symbol_pnl: List[Dict[str, float]] = field(default_factory=list)
    daily_holding_marks: List[Dict[str, float]] = field(default_factory=list)
    benchmark_bars_summary: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    account_mode: str = "MARGIN"
    realized_friction_multiplier: float = 1.0


def _historical_tbill_annual_rate(d_val: date, fallback_rate: float = 0.042) -> float:
    """
    Deterministic 3-Month US Treasury annualized yield schedule across 2021-2026
    for modeling `SGOV` / `BIL` cash-sweep carry when `SGOV` bars are not in `batch_1d`.
    """
    if d_val.year <= 2021:
        return 0.0005
    if d_val.year == 2022:
        return 0.0085 if d_val.month <= 6 else 0.0320
    if d_val.year in (2023, 2024):
        return 0.0515
    return max(0.0, float(fallback_rate or 0.042))


class BacktestEngine:
    """
    Event-driven Dual-Clock (`1d` / `hybrid_1545`) US Equities Daily Swing Backtester:
    Uses the EXACT same Daily Regime Filter + Swing Signal Engine + Scientific Exit Models + Broker Fee Schedule
    as live/paper execution — zero look-ahead bias and full transaction-cost accounting.
    """

    def __init__(
        self,
        settings: AppSettings,
        data_adapter: MarketDataAdapter,
        fee_model: Optional[FeeModelProtocol] = None,
    ) -> None:
        self.settings = settings
        self.data = data_adapter
        self.fee_model: FeeModelProtocol = fee_model or build_fee_model_for_provider(
            settings.runtime_cfg.broker_provider
        )
        self.swing_engine = DailySwingSignalEngine(
            settings.strategy_cfg.entry,
            settings.strategy_cfg.regime,
            settings.strategy_cfg.swing,
        )
        self.swing_scorer = SwingWatchlistScorer(
            settings.watchlist_cfg,
            settings.strategy_cfg.swing,
        )
        self.exit_engine = ScientificExitAndSizingEngine(
            settings.strategy_cfg.exit_models, self.fee_model
        )

    def _default_backtest_symbols(
        self,
        wide_data_available: bool,
        pit_filter: Optional[PointInTimeUniverseFilter] = None,
    ) -> List[str]:
        non_broad = [
            u for u in self.settings.watchlist_cfg.universe if u.sector != "Broad_ETF"
        ]
        if wide_data_available:
            base_syms = [u.symbol for u in non_broad]
        else:
            # Quota-safe cross-sector Core 12 when running without Alpaca keys
            ordered = sorted(non_broad, key=lambda u: u.etf_core_score, reverse=True)
            base_syms = []
            sec_counts: Dict[str, int] = {}
            for u in ordered:
                if sec_counts.get(u.sector, 0) >= 2:
                    continue
                base_syms.append(u.symbol)
                sec_counts[u.sector] = sec_counts.get(u.sector, 0) + 1
                if len(base_syms) >= 12:
                    break
        if pit_filter is not None and pit_filter.enabled:
            excluded = {"QQQ", "SPY", "SGOV", "BIL"}
            sweep_sym = (self.settings.strategy_cfg.cash_sweep.symbol or "SGOV").strip().upper()
            excluded.add(sweep_sym)
            pit_extras = [s for s in pit_filter.all_symbols() if s not in excluded]
            return list(dict.fromkeys([*base_syms, *pit_extras]))
        return base_syms

    def run_swing(
        self,
        tier_key: Optional[str] = None,
        symbols: List[str] | None = None,
        days: int = 30,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        pit_filter: Optional[PointInTimeUniverseFilter] = None,
        clock_mode: str = "1d",
        earnings_events: Optional[
            HistoricalEarningsStore | Dict[str, EarningsEvent] | Dict[str, List[EarningsEvent]]
        ] = None,
        allowed_setups: Optional[Collection[SetupType | str]] = None,
        use_adaptive_vol: bool = False,
        use_adaptive_chandelier: bool = False,
        account_mode: Optional[str] = None,
        realized_friction_multiplier: float = 1.0,
        preloaded_batch_1d: Optional[Dict[str, List[Bar]]] = None,
    ) -> BacktestResult:
        eff_clock = "hybrid_1545" if clock_mode == "hybrid_1545" else "1d"
        return self._run_swing_backtest(
            tier_key=tier_key,
            symbols=symbols,
            days=days,
            start_date=start_date,
            end_date=end_date,
            pit_filter=pit_filter,
            clock_mode=eff_clock,
            earnings_events=earnings_events,
            allowed_setups=allowed_setups,
            use_adaptive_vol=use_adaptive_vol,
            use_adaptive_chandelier=use_adaptive_chandelier,
            account_mode=account_mode,
            realized_friction_multiplier=realized_friction_multiplier,
            preloaded_batch_1d=preloaded_batch_1d,
        )

    def run(
        self,
        tier_key: Optional[str] = None,
        symbols: List[str] | None = None,
        days: int = 30,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        pit_filter: Optional[PointInTimeUniverseFilter] = None,
        clock_mode: str = "auto",
        earnings_events: Optional[
            HistoricalEarningsStore | Dict[str, EarningsEvent] | Dict[str, List[EarningsEvent]]
        ] = None,
        allowed_setups: Optional[Collection[SetupType | str]] = None,
        use_adaptive_vol: bool = False,
        use_adaptive_chandelier: bool = False,
        account_mode: Optional[str] = None,
        realized_friction_multiplier: float = 1.0,
        preloaded_batch_1d: Optional[Dict[str, List[Bar]]] = None,
    ) -> BacktestResult:
        if clock_mode in ("1d", "hybrid_1545"):
            return self._run_swing_backtest(
                tier_key=tier_key,
                symbols=symbols,
                days=days,
                start_date=start_date,
                end_date=end_date,
                pit_filter=pit_filter,
                clock_mode=clock_mode,
                earnings_events=earnings_events,
                allowed_setups=allowed_setups,
                use_adaptive_vol=use_adaptive_vol,
                use_adaptive_chandelier=use_adaptive_chandelier,
                account_mode=account_mode,
                realized_friction_multiplier=realized_friction_multiplier,
                preloaded_batch_1d=preloaded_batch_1d,
            )

        # When clock_mode == "auto":
        # Use fast `1d` Primary Clock on multi-year (> 90d) sweeps or explicit start_date,
        # and `hybrid_1545` when `15m` bars exist for short windows (falling back to `1d` if absent).
        chosen_clock = "hybrid_1545" if (days <= 90 and start_date is None) else "1d"
        res_swing = self._run_swing_backtest(
            tier_key=tier_key,
            symbols=symbols,
            days=days,
            start_date=start_date,
            end_date=end_date,
            pit_filter=pit_filter,
            clock_mode=chosen_clock,
            earnings_events=earnings_events,
            allowed_setups=allowed_setups,
            use_adaptive_vol=use_adaptive_vol,
            use_adaptive_chandelier=use_adaptive_chandelier,
            account_mode=account_mode,
            realized_friction_multiplier=realized_friction_multiplier,
            preloaded_batch_1d=preloaded_batch_1d,
        )
        if res_swing.green_bars + res_swing.rest_bars > 0 or chosen_clock == "1d":
            return res_swing
        return self._run_swing_backtest(
            tier_key=tier_key,
            symbols=symbols,
            days=days,
            start_date=start_date,
            end_date=end_date,
            pit_filter=pit_filter,
            clock_mode="1d",
            earnings_events=earnings_events,
            allowed_setups=allowed_setups,
            use_adaptive_vol=use_adaptive_vol,
            use_adaptive_chandelier=use_adaptive_chandelier,
            account_mode=account_mode,
            realized_friction_multiplier=realized_friction_multiplier,
            preloaded_batch_1d=preloaded_batch_1d,
        )

    def _run_swing_backtest(
        self,
        tier_key: Optional[str],
        symbols: List[str] | None,
        days: int,
        start_date: Optional[str],
        end_date: Optional[str],
        pit_filter: Optional[PointInTimeUniverseFilter],
        clock_mode: str = "1d",
        earnings_events: Optional[
            HistoricalEarningsStore | Dict[str, EarningsEvent] | Dict[str, List[EarningsEvent]]
        ] = None,
        allowed_setups: Optional[Collection[SetupType | str]] = None,
        use_adaptive_vol: bool = False,
        use_adaptive_chandelier: bool = False,
        account_mode: Optional[str] = None,
        realized_friction_multiplier: float = 1.0,
        preloaded_batch_1d: Optional[Dict[str, List[Bar]]] = None,
    ) -> BacktestResult:
        """
        Dual-Clock Daily Swing Backtester (`swing_1d`):
          - `clock_mode="1d"` (Primary Multi-Year Clock, `<100ms` across 6 years):
            Evaluates signals on completed day `T` bars and fills approved entries at `T+1` Open
            (with limit-gap protection), while checking stops on `T` `[open, low]` (`min(open, stop)`).
            Zero look-ahead: mutating `T_last`'s `16:00 ET` close has 0 effect on entries!
          - `clock_mode="hybrid_1545"` (Live-Parity Clock):
            Constructs the exact causal `15:40 ET partial_1d_bar` from `[09:30..15:40 ET]` `15m` bars
            appended to strictly `< cur_d` (`bisect_left`) `1d` bars, executing at `15:40 ET` close.
            Zero look-ahead: mutating ANY day's `16:00 ET` `1d` close has 0 effect on that day's decision!
        """
        resolved_tier_key = tier_key or self.settings.active_tier_key
        tier = self.settings.tiers_cfg.get_active(resolved_tier_key)
        acct_mode = (account_mode or self.settings.effective_account_mode).strip().upper()
        friction_mult = max(0.0, float(realized_friction_multiplier))
        initial_eq = tier.reference_equity_usd
        cash = initial_eq
        earnings_store = (
            earnings_events
            if isinstance(earnings_events, HistoricalEarningsStore)
            else HistoricalEarningsStore.from_mapping(earnings_events)
        )

        now_utc = datetime.now(timezone.utc)
        now_et_d = now_utc.astimezone(ET_TZ).date()
        start_d = date.fromisoformat(start_date[:10]) if start_date else None
        end_d = date.fromisoformat(end_date[:10]) if end_date else None
        fetch_days = days if start_d is None else max(days, (now_et_d - start_d).days + 10)
        history_1d_days = max(self.settings.strategy_cfg.swing.min_daily_history_bars, fetch_days + 240)

        use_preloaded = preloaded_batch_1d is not None and clock_mode == "1d"
        has_batch_api = hasattr(self.data, "get_bars_batch") and bool(
            getattr(self.data, "has_credentials", lambda: False)()
        )
        bar_cache_obj = getattr(self.data, "bar_cache", None)
        wide_cached = (
            bar_cache_obj is not None and bar_cache_obj.stats().get("distinct_symbols", 0) >= 25
        )
        wide_preloaded = use_preloaded and len(preloaded_batch_1d or {}) >= 25
        universe_map = {u.symbol: u for u in self.settings.watchlist_cfg.universe}
        target_symbols = symbols or self._default_backtest_symbols(
            wide_data_available=(has_batch_api or wide_cached or wide_preloaded),
            pit_filter=pit_filter,
        )
        sweep_cfg = self.settings.strategy_cfg.cash_sweep
        sweep_sym = (sweep_cfg.symbol or "SGOV").strip().upper()
        all_syms = list(
            dict.fromkeys(
                ["QQQ", "SPY", *([sweep_sym] if sweep_cfg.enabled else []), *target_symbols]
            )
        )

        end_dt = (
            datetime(end_d.year, end_d.month, end_d.day, 23, 59, 59, tzinfo=timezone.utc)
            if end_d
            else now_utc
        )
        start_1d_dt = (
            datetime(start_d.year, start_d.month, start_d.day, 0, 0, 0, tzinfo=timezone.utc)
            - timedelta(days=390)
            if start_d
            else None
        )

        if use_preloaded and preloaded_batch_1d is not None:
            # Ensure chronological ascending order once on entry so bisect slicing is strictly causal
            batch_1d = {
                s_k: (
                    list(b_list)
                    if len(b_list) < 2
                    or all(b_list[i].timestamp <= b_list[i + 1].timestamp for i in range(len(b_list) - 1))
                    else sorted(b_list, key=lambda b: b.timestamp)
                )
                for s_k, b_list in preloaded_batch_1d.items()
            }
            batch_15m: Dict[str, List[Bar]] = {}
        elif hasattr(self.data, "get_bars_batch") and (has_batch_api or wide_cached):
            batch_1d = self.data.get_bars_batch(  # type: ignore[attr-defined]
                all_syms, timeframe="1d", days=history_1d_days, start_dt=start_1d_dt, end_dt=end_dt
            )
            batch_15m = (
                self.data.get_bars_batch(  # type: ignore[attr-defined]
                    all_syms,
                    timeframe="15m",
                    days=fetch_days,
                    start_dt=(
                        datetime(start_d.year, start_d.month, start_d.day, 0, 0, 0, tzinfo=timezone.utc)
                        - timedelta(days=10)
                        if start_d
                        else None
                    ),
                    end_dt=end_dt,
                )
                if clock_mode == "hybrid_1545"
                else {}
            )
        else:
            batch_1d = {
                s: self.data.get_bars(s, timeframe="1d", days=history_1d_days) for s in all_syms
            }
            batch_15m = (
                {s: self.data.get_bars(s, timeframe="15m", days=fetch_days) for s in all_syms}
                if clock_mode == "hybrid_1545"
                else {}
            )

        qqq_1d = batch_1d.get("QQQ", [])
        spy_1d = batch_1d.get("SPY", [])
        sweep_1d_bars: List[Bar] = list(batch_1d.get(sweep_sym, []))
        symbol_daily: Dict[str, List[Bar]] = {
            s: batch_1d[s]
            for s in target_symbols
            if not is_treasury_sweep_symbol(s, sweep_sym) and len(batch_1d.get(s, [])) >= 20
        }

        fb = getattr(self.data, "fallback", self.data)
        sub_fb = getattr(fb, "fallback", fb)
        used_alpaca = bool(getattr(self.data, "used_alpaca", False))
        used_synth = bool(getattr(sub_fb, "used_synthetic", False))
        used_yahoo = bool(getattr(sub_fb, "used_yahoo_fallback", False))
        has_cache_bars = bar_cache_obj is not None and bar_cache_obj.stats().get("total_bars", 0) > 0
        data_source = (
            "SYNTHETIC_FAKE"
            if used_synth
            else (
                "ALPACA_MARKET_DATA"
                if used_alpaca
                else (
                    "LOCAL_BAR_CACHE"
                    if has_cache_bars and qqq_1d
                    else (
                        "PRELOADED_1D_BATCH"
                        if use_preloaded and qqq_1d
                        else ("YAHOO_FALLBACK" if used_yahoo else "MISSING_DATA")
                    )
                )
            )
        )
        warnings_list: List[str] = list(getattr(sub_fb, "fallback_warnings", []))[-5:]

        if not qqq_1d or not symbol_daily:
            return BacktestResult(
                tier_key=resolved_tier_key,
                tier_label=tier.label,
                initial_equity_usd=initial_eq,
                final_equity_usd=initial_eq,
                net_return_pct=0.0,
                gross_pnl_usd=0.0,
                total_fees_usd=0.0,
                net_pnl_usd=0.0,
                fee_drag_of_gross_pct=0.0,
                total_closed_trades=0,
                win_rate_pct=0.0,
                avg_r_multiple=0.0,
                profit_factor=0.0,
                max_drawdown_pct=0.0,
                green_bars=0,
                rest_bars=0,
                clock_mode=clock_mode,
                data_source=data_source,
                is_synthetic_data=used_synth,
                data_warnings=warnings_list or ["Insufficient daily market data for swing backtest."],
                account_mode=acct_mode,
                realized_friction_multiplier=friction_mult,
            )

        def _intraday_et_d(b: Bar) -> date:
            return b.timestamp.date() if b.timestamp.tzinfo is None else b.timestamp.astimezone(ET_TZ).date()

        def _daily_d(b: Bar) -> date:
            return daily_bar_session_date(b.timestamp)

        # Partition 15m bars by (symbol, et_date) when in hybrid_1545 mode
        intraday_by_day: Dict[str, Dict[date, List[Bar]]] = {}
        if clock_mode == "hybrid_1545":
            for sym_k, b15_list in batch_15m.items():
                by_d: Dict[date, List[Bar]] = {}
                for b in b15_list:
                    by_d.setdefault(_intraday_et_d(b), []).append(b)
                intraday_by_day[sym_k] = by_d

        daily_by_date: Dict[str, Dict[date, tuple[int, Bar]]] = {}
        sym_1d_dates: Dict[str, List[date]] = {}
        sym_1d_atrs: Dict[str, List[float]] = {}
        for s_k, d_list in {**symbol_daily, "QQQ": qqq_1d, "SPY": spy_1d}.items():
            daily_by_date[s_k] = {_daily_d(b): (idx, b) for idx, b in enumerate(d_list)}
            sym_1d_dates[s_k] = [_daily_d(b) for b in d_list]
            sym_1d_atrs[s_k] = compute_wilder_atr_series(d_list, 14)

        if clock_mode == "hybrid_1545":
            qqq_days_15m = sorted(intraday_by_day.get("QQQ", {}).keys())
            session_dates = qqq_days_15m[-days:] if not start_d else [
                d for d in qqq_days_15m if (start_d <= d) and (end_d is None or d <= end_d)
            ]
        else:
            all_q_dates = sym_1d_dates["QQQ"]
            if start_d:
                session_dates = [d for d in all_q_dates if d >= start_d and (end_d is None or d <= end_d)]
            else:
                session_dates = all_q_dates[-days:]

        positions: Dict[str, OpenPosition] = {}
        queued_next_open: List[tuple[Any, Any]] = []  # (PositionPlan, EntrySignal) queued for T+1 open in 1d mode
        closed_trades: List[Dict[str, Any]] = []
        daily_realized_pnl: Dict[date, float] = {}
        unsettled_sell_proceeds_by_date: Dict[date, float] = {}
        day_trade_dates: List[date] = []
        buy_dates: List[date] = []
        stop_episode_dates: List[date] = []
        cooldown_until_d: Optional[date] = None
        cooldown_watermark_idx: int = 0
        sl_cfg = self.settings.strategy_cfg.daemon.stoploss_guard

        total_fees = 0.0
        gross_pnl_total = 0.0
        sweep_carry_total = 0.0
        extra_friction_cum = 0.0
        extra_sweep_friction_cum = 0.0
        swept_shares = 0
        swept_px = max(1.0, float(sweep_cfg.default_share_price_usd or 100.30))
        prev_sweep_px: Optional[float] = None
        swept_last_buy_d: Optional[date] = None
        peak_equity = initial_eq
        max_dd_pct = 0.0
        green_days = 0
        rest_days = 0
        equity_curve: List[Dict[str, Any]] = []
        daily_equity_exact: List[float] = []
        daily_symbol_pnl: List[Dict[str, float]] = []
        daily_holding_marks: List[Dict[str, float]] = []
        eval_days: List[date] = []

        def _causal_sweep_price_for_day(d_val: date, dec_ts_utc: datetime) -> Optional[float]:
            if not sweep_1d_bars:
                return None
            if clock_mode == "hybrid_1545":
                part_sw = build_causal_partial_1d_bar(
                    sweep_sym,
                    intraday_by_day.get(sweep_sym, {}).get(d_val, []),
                    decision_ts_utc=dec_ts_utc,
                )
                c_sw = build_strictly_causal_daily_series(
                    sweep_1d_bars,
                    as_of_date=d_val,
                    partial_today_bar=part_sw,
                    include_completed_as_of=False,
                )
            else:
                c_sw = build_strictly_causal_daily_series(
                    sweep_1d_bars,
                    as_of_date=d_val,
                    include_completed_as_of=True,
                )
            return float(c_sw[-1].close) if c_sw and c_sw[-1].close > 0 else None

        def _decision_cutoff_utc(d_val: date) -> datetime:
            close_t = session_close_time(d_val)
            # 15:45 ET normal / 12:45 ET early-close: admits completed [09:30..15:30 ET] bars up to 15:45 ET
            dec_mins = (close_t.hour * 60 + close_t.minute) - 15
            et_dt = datetime.combine(d_val, dt_time(dec_mins // 60, dec_mins % 60), tzinfo=ET_TZ)
            return et_dt.astimezone(timezone.utc)

        def _record_exit(
            sym: str,
            pos: OpenPosition,
            sell_qty: float,
            exit_px: float,
            reason_str: str,
            exit_dt: datetime,
            exit_d: date,
        ) -> float:
            nonlocal cash, total_fees, gross_pnl_total, cooldown_until_d, cooldown_watermark_idx
            sell_fee = self.fee_model.estimate_leg(sell_qty, exit_px, OrderSide.SELL).total_friction_usd
            net_proceeds = sell_qty * exit_px - sell_fee
            cash += net_proceeds
            unsettled_sell_proceeds_by_date[exit_d] = unsettled_sell_proceeds_by_date.get(exit_d, 0.0) + max(0.0, net_proceeds)
            if pos.entry_time.astimezone(ET_TZ).date() == exit_d:
                day_trade_dates.append(exit_d)
            total_fees += sell_fee
            alloc_buy = float(pos.metadata.get("buy_fee_usd", 0.0)) * (sell_qty / max(1e-6, pos.initial_shares))
            leg_gross = (exit_px - pos.entry_price) * sell_qty
            leg_fee = alloc_buy + sell_fee
            leg_net_1x = leg_gross - leg_fee
            leg_fee_stressed = leg_fee * friction_mult
            leg_net_stressed = leg_gross - leg_fee_stressed
            gross_pnl_total += leg_gross
            daily_realized_pnl[exit_d] = daily_realized_pnl.get(exit_d, 0.0) + leg_net_1x
            r_mult_1x = leg_net_1x / max(0.01, pos.risk_per_share * sell_qty)
            r_mult_stressed = leg_net_stressed / max(0.01, pos.risk_per_share * sell_qty)
            closed_trades.append(
                {
                    "symbol": sym,
                    "setup": pos.setup,
                    "shares": round(sell_qty, 4),
                    "entry_price": round(pos.entry_price, 2),
                    "exit_price": round(exit_px, 2),
                    "gross_pnl_usd": round(leg_gross, 2),
                    "fee_usd": round(leg_fee_stressed, 2),
                    "net_pnl_usd": round(leg_net_stressed, 2),
                    "r_multiple": round(r_mult_stressed, 2),
                    "exit_reason": reason_str,
                    "entry_time": pos.entry_time.isoformat(),
                    "exit_time": exit_dt.isoformat(),
                }
            )
            pos.shares = round(pos.shares - sell_qty, 6)
            if pos.shares <= 1e-5:
                del positions[sym]
                if reason_str == "INITIAL_ATR_STOP" and r_mult_1x < -0.05 and sl_cfg.enabled:
                    stop_episode_dates.append(exit_d)
                    unconsumed = stop_episode_dates[cooldown_watermark_idx:]
                    in_win = [
                        sd for sd in unconsumed if count_trading_days_between(sd, exit_d) <= sl_cfg.lookback_trading_days
                    ]
                    if len(in_win) >= sl_cfg.max_stops_in_window:
                        cooldown_until_d = add_trading_days(exit_d, sl_cfg.cooldown_trading_days)
                        cooldown_watermark_idx = len(stop_episode_dates)
            return sell_fee

        for cur_d in session_dates:
            if end_d and cur_d > end_d:
                continue
            eval_days.append(cur_d)
            dec_utc = _decision_cutoff_utc(cur_d)
            swept_sold_today = False
            day_sym_pnl_1x: Dict[str, float] = {}
            day_sym_extra_fee: Dict[str, float] = {}

            # Accrue causal overnight Treasury cash-sweep yield on `swept_shares` held from prior trading day
            # (applying `after_tax_yield_haircut` for 10% NRA W-8BEN dividend withholding realism)
            cur_bar_sw_px = _causal_sweep_price_for_day(cur_d, dec_utc)
            if cur_bar_sw_px is not None:
                swept_px = cur_bar_sw_px
            tax_haircut = max(0.0, min(1.0, float(sweep_cfg.after_tax_yield_haircut or 0.90)))
            half_spread_per_sh = 0.5 * max(0.0, float(sweep_cfg.spread_per_share_usd or 0.01))
            if sweep_cfg.enabled and swept_shares > 0 and swept_last_buy_d is not None and swept_last_buy_d < cur_d:
                if cur_bar_sw_px is not None and prev_sweep_px is not None and prev_sweep_px > 0:
                    raw_sw_ret = (cur_bar_sw_px - prev_sweep_px) / prev_sweep_px
                    daily_sw_ret = raw_sw_ret * tax_haircut if raw_sw_ret > 0 else raw_sw_ret
                else:
                    # `fallback_annual_yield_pct` is already post-tax; historical pre-2025 gross rates apply `tax_haircut`
                    gross_or_net_rate = _historical_tbill_annual_rate(cur_d, sweep_cfg.fallback_annual_yield_pct)
                    eff_annual_rate = (
                        gross_or_net_rate * tax_haircut
                        if cur_d.year <= 2024
                        else gross_or_net_rate
                    )
                    daily_sw_ret = eff_annual_rate / 252.0
                day_carry = round(swept_shares * swept_px * daily_sw_ret, 6)
                cash += day_carry
                gross_pnl_total += day_carry
                sweep_carry_total += day_carry
                day_sym_pnl_1x[sweep_sym] = day_sym_pnl_1x.get(sweep_sym, 0.0) + day_carry
            prev_sweep_px = cur_bar_sw_px if cur_bar_sw_px is not None else swept_px

            # 0. In pure `1d` mode, execute T-1 queued entries at `cur_d` Open (09:30 ET)
            if clock_mode == "1d" and queued_next_open:
                open_utc = datetime.combine(cur_d, dt_time(9, 30), tzinfo=ET_TZ).astimezone(timezone.utc)
                for q_plan, q_sig in queued_next_open:
                    if len(positions) >= tier.max_concurrent_positions or q_plan.symbol in positions:
                        continue
                    pair = daily_by_date.get(q_plan.symbol, {}).get(cur_d)
                    if pair is None:
                        continue
                    open_px = pair[1].open
                    # Limit order gap protection: skip if opening auction gapped >1.2% past planned limit
                    if open_px > q_plan.limit_price * 1.012:
                        continue
                    fill_px = round(open_px, 2)
                    buy_fee = self.fee_model.estimate_leg(q_plan.shares, fill_px, OrderSide.BUY).total_friction_usd
                    cost = q_plan.shares * fill_px + buy_fee
                    uninvested_cash = max(0.0, cash - swept_shares * swept_px)
                    if cost > uninvested_cash + 1e-6 and swept_shares > 0 and (swept_last_buy_d is None or swept_last_buy_d < cur_d):
                        sh_liq = min(swept_shares, max(1, int(math.ceil((cost - uninvested_cash) / max(0.01, swept_px)))))
                        sw_sell_fee = (
                            self.fee_model.estimate_leg(float(sh_liq), swept_px, OrderSide.SELL, slippage_bps=0.0).hard_fee_usd
                            + round(sh_liq * half_spread_per_sh, 4)
                        )
                        cash -= sw_sell_fee
                        total_fees += sw_sell_fee
                        sweep_carry_total -= sw_sell_fee
                        day_sym_pnl_1x[sweep_sym] = day_sym_pnl_1x.get(sweep_sym, 0.0) - sw_sell_fee
                        extra_sw = (friction_mult - 1.0) * sw_sell_fee
                        if extra_sw != 0.0:
                            day_sym_extra_fee[sweep_sym] = day_sym_extra_fee.get(sweep_sym, 0.0) + extra_sw
                            extra_friction_cum += extra_sw
                            extra_sweep_friction_cum += extra_sw
                        swept_shares -= sh_liq
                        swept_sold_today = True
                    if cost > cash:
                        continue
                    cash -= cost
                    total_fees += buy_fee
                    day_sym_pnl_1x[q_plan.symbol] = day_sym_pnl_1x.get(q_plan.symbol, 0.0) - buy_fee
                    extra_buy = (friction_mult - 1.0) * buy_fee
                    if extra_buy != 0.0:
                        day_sym_extra_fee[q_plan.symbol] = day_sym_extra_fee.get(q_plan.symbol, 0.0) + extra_buy
                        extra_friction_cum += extra_buy
                    buy_dates.append(cur_d)
                    safe_stop = min(q_plan.initial_stop, round(fill_px * 0.99, 2))
                    positions[q_plan.symbol] = OpenPosition(
                        symbol=q_plan.symbol,
                        sector=q_plan.sector,
                        shares=q_plan.shares,
                        initial_shares=q_plan.shares,
                        entry_price=fill_px,
                        entry_time=open_utc,
                        initial_stop=safe_stop,
                        current_stop=safe_stop,
                        highest_price=fill_px,
                        risk_per_share=max(0.01, round(fill_px - safe_stop, 4)),
                        entry_atr_1d=q_sig.atr_14,
                        setup=q_plan.setup.value,
                        metadata={"buy_fee_usd": buy_fee, "last_mark_price": fill_px},
                    )
                queued_next_open = []

            # Build causal bars for `cur_d` in `hybrid_1545` mode
            qqq_partial = (
                build_causal_partial_1d_bar(
                    "QQQ", intraday_by_day.get("QQQ", {}).get(cur_d, []), decision_ts_utc=dec_utc
                )
                if clock_mode == "hybrid_1545"
                else None
            )
            spy_partial = (
                build_causal_partial_1d_bar(
                    "SPY", intraday_by_day.get("SPY", {}).get(cur_d, []), decision_ts_utc=dec_utc
                )
                if clock_mode == "hybrid_1545"
                else None
            )
            uni_partials: Optional[Dict[str, Optional[Bar]]] = (
                {
                    s_sym: build_causal_partial_1d_bar(
                        s_sym, intraday_by_day.get(s_sym, {}).get(cur_d, []), decision_ts_utc=dec_utc
                    )
                    for s_sym in symbol_daily.keys()
                }
                if clock_mode == "hybrid_1545"
                else None
            )

            # 1. Step existing open positions
            for sym in list(positions.keys()):
                pos = positions[sym]
                if clock_mode == "hybrid_1545":
                    step_bar = uni_partials.get(sym) if uni_partials is not None else None
                    if step_bar is None:
                        continue
                    causal_d = build_strictly_causal_daily_series(
                        symbol_daily[sym], as_of_date=cur_d, partial_today_bar=step_bar
                    )
                    atr_val = compute_wilder_atr_series(causal_d[-35:], 14)[-1] if causal_d else pos.entry_atr_1d
                    causal_slice = causal_d
                else:
                    pair = daily_by_date.get(sym, {}).get(cur_d)
                    if pair is None:
                        continue
                    d_idx, step_bar = pair
                    atr_val = sym_1d_atrs[sym][d_idx]
                    causal_slice = symbol_daily[sym][: d_idx + 1]

                chandelier_mult: Optional[float] = (
                    compute_daily_efficiency_atr_mult(
                        [b.close for b in causal_slice[-25:]],
                        base_mult=self.exit_engine.cfg.chandelier_atr_1d_multiplier,
                    )
                    if use_adaptive_chandelier
                    else None
                )
                prev_mark = float(pos.metadata.get("last_mark_price") or pos.entry_price)
                pos.metadata["last_mark_price"] = step_bar.close
                upcoming_pos_ev, _ = earnings_store.resolve_for_date(sym, cur_d)
                act = self.exit_engine.step_daily_position(
                    pos=pos,
                    daily_bar=step_bar,
                    atr_1d=atr_val,
                    tier=tier,
                    upcoming_earnings=upcoming_pos_ev,
                    is_new_day=True,
                    chandelier_atr_mult_override=chandelier_mult,
                )
                if act.should_exit and act.shares_to_sell > 0:
                    sell_qty = act.shares_to_sell
                    exit_px = act.exit_price
                    sell_fee = _record_exit(
                        sym,
                        pos,
                        sell_qty,
                        exit_px,
                        act.reason.value if act.reason else "EXIT",
                        dec_utc,
                        cur_d,
                    )
                    day_sym_pnl_1x[sym] = (
                        day_sym_pnl_1x.get(sym, 0.0)
                        + sell_qty * (exit_px - prev_mark)
                        - sell_fee
                    )
                    extra_sell = (friction_mult - 1.0) * sell_fee
                    if extra_sell != 0.0:
                        day_sym_extra_fee[sym] = day_sym_extra_fee.get(sym, 0.0) + extra_sell
                        extra_friction_cum += extra_sell
                    rem_pos = positions.get(sym)
                    if rem_pos is not None and rem_pos.shares > 0.0:
                        day_sym_pnl_1x[sym] = (
                            day_sym_pnl_1x.get(sym, 0.0)
                            + rem_pos.shares * (step_bar.close - prev_mark)
                        )
                else:
                    day_sym_pnl_1x[sym] = (
                        day_sym_pnl_1x.get(sym, 0.0)
                        + pos.shares * (step_bar.close - prev_mark)
                    )

            # Pre-Step-3 1.0x mark-to-market equity (used strictly for Step 3 sizing, risk checks, and Step 4 reserve)
            pos_mkt = sum(
                p.shares * float(p.metadata.get("last_mark_price") or p.entry_price)
                for p in positions.values()
            )
            curr_eq = cash + pos_mkt

            # 2. Evaluate Daily Macro & Breadth Regime
            include_today_1d = clock_mode == "1d"
            regime = self.swing_engine.evaluate_regime(
                qqq_daily=qqq_1d,
                spy_daily=spy_1d,
                universe_daily=symbol_daily,
                as_of_date=cur_d,
                qqq_partial_bar=qqq_partial,
                spy_partial_bar=spy_partial,
                universe_partial_bars=uni_partials,
                include_completed_as_of=include_today_1d,
                use_adaptive_vol=use_adaptive_vol,
            )
            if regime.light == RegimeLight.GREEN:
                green_days += 1
            else:
                rest_days += 1

            # 3. Entry Evaluation (SwingWatchlistScorer + Daily Loss Breaker + StoplossGuard + Heat + Correlation)
            can_eval_entries = (
                regime.light != RegimeLight.RED
                and daily_realized_pnl.get(cur_d, 0.0) > -abs(curr_eq * tier.max_daily_loss_pct)
                and (cooldown_until_d is None or cur_d > cooldown_until_d)
                and len(positions) < tier.max_concurrent_positions
            )
            queued_notional_today = 0.0
            if can_eval_entries:
                eligible_syms = [
                    s for s in symbol_daily.keys() if pit_filter is None or pit_filter.is_member_on(s, cur_d)
                ]
                pit_universe = [
                    universe_map[s]
                    if s in universe_map
                    else UniverseSecurity(
                        symbol=s,
                        sector=(pit_filter.get_sector(s) if pit_filter else None) or "Technology",
                        cik="",
                        etf_core_score=0.82,
                        baseline_inst_pct=0.72,
                    )
                    for s in eligible_syms
                ]
                scored_list = self.swing_scorer.rank_swing_universe(
                    quotes={},
                    daily_bars_map=symbol_daily,
                    qqq_daily_bars=qqq_1d,
                    regime_light=regime.light,
                    as_of_date=cur_d,
                    earnings_events=earnings_store.resolve_upcoming_map(cur_d, eligible_syms),
                    qqq_partial_bar=qqq_partial,
                    partial_bars_map=uni_partials,
                    include_completed_as_of=include_today_1d,
                    universe_override=pit_universe,
                )
                scored_rows = [
                    {
                        "symbol": c.symbol,
                        "sector": c.sector,
                        "price": c.price,
                        "total_score": c.total_score,
                        "passed_hard_filters": c.passed_hard_filters,
                        "filter_reason": c.filter_reason,
                    }
                    for c in scored_list
                ]
                top_candidates = self.swing_scorer.select_active_top_n(scored_rows)

                pos_scale = (
                    1.0
                    if regime.light == RegimeLight.GREEN
                    else self.settings.strategy_cfg.regime.yellow_position_scale
                )
                batch_pending_syms = set(positions.keys()) | {qp.symbol for qp, _ in queued_next_open}
                avail_cash = cash - sum(qp.notional_usd for qp, _ in queued_next_open)
                queued_active_buys: List[Dict[str, Any]] = [
                    {
                        "symbol": qp.symbol,
                        "shares": qp.shares,
                        "filled_shares": 0.0,
                        "limit_price": qp.limit_price,
                        "plan_json": json.dumps(
                            {
                                "risk_per_share": qp.risk_per_share,
                                "initial_stop": qp.initial_stop,
                                "sector": qp.sector,
                            }
                        ),
                    }
                    for qp, _ in queued_next_open
                ]

                for cand_row in top_candidates:
                    sym = str(cand_row["symbol"])
                    if sym in batch_pending_syms:
                        continue
                    buys_today = sum(1 for bd in buy_dates if bd == cur_d) + len(queued_next_open)
                    buys_7d = sum(1 for bd in buy_dates if (cur_d - bd).days <= 7) + len(queued_next_open)
                    if buys_today >= tier.max_trades_per_day or buys_7d >= tier.max_trades_per_week:
                        break

                    sector = str(cand_row["sector"])
                    wl_score = float(cand_row["total_score"])
                    part_bar = uni_partials.get(sym) if uni_partials is not None else None
                    if clock_mode == "hybrid_1545" and part_bar is None:
                        continue

                    upcoming_ev, past_ev = earnings_store.resolve_for_date(sym, cur_d)
                    sig = self.swing_engine.evaluate_entry(
                        symbol=sym,
                        sector=sector,
                        regime_light=regime.light,
                        watchlist_score=wl_score,
                        stock_daily_bars=symbol_daily[sym],
                        qqq_daily_bars=qqq_1d,
                        as_of_date=cur_d,
                        partial_today_bar=part_bar,
                        qqq_partial_bar=qqq_partial,
                        upcoming_earnings=upcoming_ev,
                        past_earnings=past_ev,
                        include_completed_as_of=include_today_1d,
                        allowed_setups=allowed_setups,
                    )
                    if sig is None:
                        continue

                    # In `1d` mode, entries execute on `T+1` open (when `cur_d` sales have already settled T+1);
                    # in `hybrid_1545` mode, entries execute at `15:45 ET` on `cur_d` (same-day `cur_d` sales unsettled!).
                    raw_settled: Optional[float] = None
                    can_liq_sweep_today = (
                        swept_shares > 0
                        and (swept_last_buy_d is None or swept_last_buy_d < cur_d)
                        and (
                            clock_mode == "1d"
                            or (acct_mode == "MARGIN" and curr_eq >= 2000.0)
                            or not sweep_cfg.require_settled_or_margin
                        )
                    )
                    uninvested_avail = max(0.0, avail_cash - swept_shares * swept_px)
                    sizing_avail_cash = (
                        avail_cash if can_liq_sweep_today else uninvested_avail
                    )
                    if acct_mode == "CASH":
                        unsettled_now = 0.0 if clock_mode == "1d" else unsettled_sell_proceeds_by_date.get(cur_d, 0.0)
                        base_cash_for_settled = cash if can_liq_sweep_today else max(0.0, cash - swept_shares * swept_px)
                        raw_settled = max(0.0, base_cash_for_settled - unsettled_now)
                        queued_cost = sum(float(o["shares"]) * float(o["limit_price"]) for o in queued_active_buys)
                        sizing_avail_cash = min(sizing_avail_cash, max(0.0, raw_settled - queued_cost))

                    plan, st = self.exit_engine.build_swing_position_plan(
                        signal=sig,
                        account_equity_usd=curr_eq,
                        available_cash_usd=sizing_avail_cash * 0.992,
                        tier=tier,
                        position_scale=pos_scale,
                    )
                    if plan is None or st != "APPROVED":
                        continue

                    # Delegate all portfolio risk & correlation checks to the single shared pure kernel!
                    corr_ref_d = add_trading_days(cur_d, 1) if include_today_1d else cur_d
                    win_5d_start = add_trading_days(cur_d, -4)
                    dt_5d = sum(1 for d_dt in day_trade_dates if win_5d_start <= d_dt <= cur_d) if acct_mode == "MARGIN" else 0
                    risk_dec = evaluate_pure_portfolio_risk(
                        plan=plan,
                        tier=tier,
                        account_equity_usd=curr_eq,
                        open_positions=positions,
                        active_buys=queued_active_buys,
                        extra_pending_symbols=batch_pending_syms,
                        daily_pnl_usd=daily_realized_pnl.get(cur_d, 0.0),
                        buys_today=buys_today,
                        buys_7d=buys_7d,
                        raw_settled_cash_usd=raw_settled,
                        account_mode=acct_mode,
                        rolling_5d_day_trades=dt_5d,
                        daily_bars_map=symbol_daily,
                        as_of_date=corr_ref_d,
                        enforce_swing_heat=True,
                        corr_lookback_days=self.settings.strategy_cfg.swing.correlation_lookback_days,
                        sweep_symbol=sweep_sym,
                    )
                    if not risk_dec.allowed:
                        continue

                    if clock_mode == "1d":
                        queued_next_open.append((plan, sig))
                        queued_active_buys.append(
                            {
                                "symbol": plan.symbol,
                                "shares": plan.shares,
                                "filled_shares": 0.0,
                                "limit_price": plan.limit_price,
                                "plan_json": json.dumps(
                                    {
                                        "risk_per_share": plan.risk_per_share,
                                        "initial_stop": plan.initial_stop,
                                        "sector": plan.sector,
                                    }
                                ),
                            }
                        )
                        batch_pending_syms.add(sym)
                        avail_cash -= plan.notional_usd
                        queued_notional_today += plan.notional_usd
                        if len(batch_pending_syms) >= tier.max_concurrent_positions:
                            break
                    else:
                        buy_fee = self.fee_model.estimate_leg(plan.shares, plan.entry_price, OrderSide.BUY).total_friction_usd
                        cost = plan.shares * plan.entry_price + buy_fee
                        uninvested_now = max(0.0, cash - swept_shares * swept_px)
                        if cost > uninvested_now + 1e-6:
                            if not can_liq_sweep_today:
                                continue
                            sh_liq = min(swept_shares, max(1, int(math.ceil((cost - uninvested_now) / max(0.01, swept_px)))))
                            sw_sell_fee = (
                                self.fee_model.estimate_leg(float(sh_liq), swept_px, OrderSide.SELL, slippage_bps=0.0).hard_fee_usd
                                + round(sh_liq * half_spread_per_sh, 4)
                            )
                            cash -= sw_sell_fee
                            total_fees += sw_sell_fee
                            sweep_carry_total -= sw_sell_fee
                            day_sym_pnl_1x[sweep_sym] = day_sym_pnl_1x.get(sweep_sym, 0.0) - sw_sell_fee
                            extra_sw = (friction_mult - 1.0) * sw_sell_fee
                            if extra_sw != 0.0:
                                day_sym_extra_fee[sweep_sym] = day_sym_extra_fee.get(sweep_sym, 0.0) + extra_sw
                                extra_friction_cum += extra_sw
                                extra_sweep_friction_cum += extra_sw
                            swept_shares -= sh_liq
                            swept_sold_today = True
                        if cost > cash:
                            continue
                        cash -= cost
                        avail_cash = cash
                        total_fees += buy_fee
                        day_sym_pnl_1x[sym] = day_sym_pnl_1x.get(sym, 0.0) - buy_fee
                        extra_buy = (friction_mult - 1.0) * buy_fee
                        if extra_buy != 0.0:
                            day_sym_extra_fee[sym] = day_sym_extra_fee.get(sym, 0.0) + extra_buy
                            extra_friction_cum += extra_buy
                        buy_dates.append(cur_d)
                        positions[sym] = OpenPosition(
                            symbol=sym,
                            sector=sector,
                            shares=plan.shares,
                            initial_shares=plan.shares,
                            entry_price=plan.entry_price,
                            entry_time=dec_utc,
                            initial_stop=plan.initial_stop,
                            current_stop=plan.initial_stop,
                            highest_price=plan.entry_price,
                            risk_per_share=plan.risk_per_share,
                            entry_atr_1d=sig.atr_14,
                            setup=plan.setup.value,
                            metadata={"buy_fee_usd": buy_fee, "last_mark_price": plan.entry_price},
                        )
                        batch_pending_syms.add(sym)
                        if len(positions) >= tier.max_concurrent_positions:
                            break

            # 4. Post-Decision Idle Cash Treasury Sweep (`SGOV` / `BIL`, zero same-day round-trip PDT churn)
            if sweep_cfg.enabled and not swept_sold_today:
                uninvested_eod = max(0.0, cash - queued_notional_today - swept_shares * swept_px)
                reserve_eod = curr_eq * max(0.0, sweep_cfg.reserve_buffer_pct)
                sweepable_eod = max(0.0, uninvested_eod - reserve_eod)
                if acct_mode == "CASH":
                    unsettled_eod = unsettled_sell_proceeds_by_date.get(cur_d, 0.0)
                    sweepable_eod = min(
                        sweepable_eod,
                        max(0.0, uninvested_eod - unsettled_eod - reserve_eod),
                    )
                if sweepable_eod >= sweep_cfg.min_sweep_cash_usd:
                    add_sw_sh = int(math.floor(sweepable_eod / max(0.01, swept_px + half_spread_per_sh)))
                    if add_sw_sh >= 1:
                        sw_buy_spread_cost = round(add_sw_sh * half_spread_per_sh, 4)
                        cash -= sw_buy_spread_cost
                        total_fees += sw_buy_spread_cost
                        sweep_carry_total -= sw_buy_spread_cost
                        day_sym_pnl_1x[sweep_sym] = day_sym_pnl_1x.get(sweep_sym, 0.0) - sw_buy_spread_cost
                        extra_sw_buy = (friction_mult - 1.0) * sw_buy_spread_cost
                        if extra_sw_buy != 0.0:
                            day_sym_extra_fee[sweep_sym] = day_sym_extra_fee.get(sweep_sym, 0.0) + extra_sw_buy
                            extra_friction_cum += extra_sw_buy
                            extra_sweep_friction_cum += extra_sw_buy
                        swept_shares += add_sw_sh
                        swept_last_buy_d = cur_d

            # 5. True Post-Step-4 EOD Equity, Conservation Symbol P&L & Holdings Snapshot
            eod_pos_mkt = sum(
                p.shares * float(p.metadata.get("last_mark_price") or p.entry_price)
                for p in positions.values()
            )
            eod_eq_stressed = (cash + eod_pos_mkt) - extra_friction_cum
            peak_equity = max(peak_equity, eod_eq_stressed)
            dd_now = ((peak_equity - eod_eq_stressed) / peak_equity) * 100.0 if peak_equity > 0 else 0.0
            max_dd_pct = max(max_dd_pct, dd_now)
            equity_curve.append(
                {
                    "timestamp": dec_utc.isoformat(),
                    "date": cur_d.isoformat(),
                    "equity_usd": round(eod_eq_stressed, 2),
                    "regime": regime.light.value,
                }
            )
            daily_equity_exact.append(eod_eq_stressed)
            day_sym_pnl_stressed = {
                s: day_sym_pnl_1x.get(s, 0.0) - day_sym_extra_fee.get(s, 0.0)
                for s in (set(day_sym_pnl_1x) | set(day_sym_extra_fee))
            }
            daily_symbol_pnl.append(day_sym_pnl_stressed)
            holdings_map: Dict[str, float] = {
                s: round(p.shares * float(p.metadata.get("last_mark_price") or p.entry_price), 2)
                for s, p in positions.items()
            }
            if swept_shares > 0:
                holdings_map[sweep_sym] = round(swept_shares * swept_px, 2)
            daily_holding_marks.append(holdings_map)

        final_pos_val = sum(
            p.shares * float(p.metadata.get("last_mark_price") or p.entry_price)
            for p in positions.values()
        )
        final_eq = (cash + final_pos_val) - extra_friction_cum
        net_pnl = final_eq - initial_eq
        total_fees_out = total_fees * friction_mult
        sweep_carry_out = sweep_carry_total - extra_sweep_friction_cum
        wins = sum(1 for t in closed_trades if t["net_pnl_usd"] > 0)
        win_rate = (wins / len(closed_trades) * 100.0) if closed_trades else 0.0
        avg_r = sum(t["r_multiple"] for t in closed_trades) / len(closed_trades) if closed_trades else 0.0
        gross_wins = sum(t["net_pnl_usd"] for t in closed_trades if t["net_pnl_usd"] > 0)
        gross_losses = abs(sum(t["net_pnl_usd"] for t in closed_trades if t["net_pnl_usd"] < 0))
        profit_factor = (
            (gross_wins / gross_losses) if gross_losses > 0.01 else (9.99 if gross_wins > 0 else 0.0)
        )
        fee_drag = (total_fees_out / abs(gross_pnl_total)) * 100.0 if abs(gross_pnl_total) > 0.01 else 0.0

        benchmark_bars_summary: Dict[str, Dict[str, Any]] = {}
        if eval_days:
            first_eval_d = eval_days[0]
            last_eval_d = eval_days[-1]
            for bench_sym, bench_bars in (("QQQ", qqq_1d), ("SPY", spy_1d)):
                in_win = [b for b in bench_bars if first_eval_d <= _daily_d(b) <= last_eval_d]
                if in_win:
                    first_b = in_win[0]
                    last_b = in_win[-1]
                    benchmark_bars_summary[bench_sym] = {
                        "first_date": _daily_d(first_b).isoformat(),
                        "first_open": float(first_b.open),
                        "last_date": _daily_d(last_b).isoformat(),
                        "last_close": float(last_b.close),
                    }

        return BacktestResult(
            tier_key=resolved_tier_key,
            tier_label=tier.label,
            initial_equity_usd=round(initial_eq, 2),
            final_equity_usd=round(final_eq, 2),
            net_return_pct=round((net_pnl / initial_eq) * 100.0, 2),
            gross_pnl_usd=round(gross_pnl_total, 2),
            total_fees_usd=round(total_fees_out, 2),
            net_pnl_usd=round(net_pnl, 2),
            fee_drag_of_gross_pct=round(fee_drag, 2) if math.isfinite(fee_drag) else 0.0,
            total_closed_trades=len(closed_trades),
            win_rate_pct=round(win_rate, 1),
            avg_r_multiple=round(avg_r, 2),
            profit_factor=round(profit_factor, 2),
            max_drawdown_pct=round(max_dd_pct, 2),
            green_bars=green_days,
            rest_bars=rest_days,
            period_start=eval_days[0].isoformat() if eval_days else "",
            period_end=eval_days[-1].isoformat() if eval_days else "",
            clock_mode=clock_mode,
            data_source=data_source,
            is_synthetic_data=used_synth,
            data_warnings=warnings_list,
            equity_curve=equity_curve,
            trades=closed_trades,
            sweep_carry_usd=round(sweep_carry_out, 2),
            daily_equity_exact=daily_equity_exact,
            daily_symbol_pnl=daily_symbol_pnl,
            daily_holding_marks=daily_holding_marks,
            benchmark_bars_summary=benchmark_bars_summary,
            account_mode=acct_mode,
            realized_friction_multiplier=friction_mult,
        )
