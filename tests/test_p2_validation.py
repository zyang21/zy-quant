from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time as dt_time, timedelta, timezone
import json
import math
import sqlite3
from pathlib import Path
from typing import Any, List

from zy_quant.backtest.engine import BacktestEngine
from zy_quant.backtest.walk_forward import (
    _regime_passes_g8,
    build_risk_xray,
    compute_drawdown_xray,
    compute_euler_holding_volatility,
    compute_open_anchored_benchmark_returns,
    run_g8_challenger_gate,
    run_g8_setup_ablation,
    run_walk_forward_suite,
)
from zy_quant.cli import build_parser
from zy_quant.config import AlpacaDataConfig, AppSettings, UniverseSecurity
from zy_quant.fees import SchwabZeroFeeModel
from zy_quant.gateway.alpaca_adapter import AlpacaMarketDataAdapter, build_causal_partial_1d_bar
from zy_quant.gateway.yfinance_adapter import YahooMarketDataAdapter
from zy_quant.intel.earnings_calendar import (
    HistoricalEarningsStore,
    classify_earnings_timestamp_et,
)
from zy_quant.intel.market_hours import ET_TZ, add_trading_days
from zy_quant.intel.regime import DailyRegimeDetector
from zy_quant.intel.universe_manager import (
    LIQUID_US_EQUITY_CANDIDATES,
    PointInTimeUniverseFilter,
    rebalance_universe_with_buffer,
)
from zy_quant.models import Bar, EarningsEvent, OpenPosition, RegimeLight, SetupType
from zy_quant.risk.mandate_gate import resolve_single_asset_cap_pct
from zy_quant.storage.bar_cache import HistoricalBarCache
from zy_quant.storage.state_store import StateStore
from zy_quant.strategy.adaptive import (
    compute_adaptive_vol_thresholds,
    compute_daily_efficiency_atr_mult,
)
from zy_quant.strategy.exit_models import ScientificExitAndSizingEngine
from zy_quant.strategy.signals_swing import DailySwingSignalEngine


def test_tier_calibration_schwab_swing_profiles() -> None:
    """
    Verifies all five Schwab $0-commission swing tiers load with calibrated slot counts,
    position/single-equity caps, risk budgets, weekly trade caps, min notional floors,
    edge-to-fee multiples, swing-cap enforcement, and zero obsolete T+0 config fields.
    """
    settings = AppSettings.load()
    tiers = settings.tiers_cfg.tiers

    expected_keys = ("tier_1k", "tier_3k", "tier_10k", "tier_25k", "tier_100k")
    removed_t0_fields = (
        "_".join(("enable", "t0", "eod", "exit")),
        "_".join(("eod", "weak", "exit", "below", "r")),
        "_".join(("friday", "min", "cushion", "r")),
    )
    for key in expected_keys:
        assert key in tiers
        profile = tiers[key]
        for legacy_field in removed_t0_fields:
            assert not hasattr(profile, legacy_field)
            assert legacy_field not in type(profile).model_fields

    t1k = tiers["tier_1k"]
    assert t1k.label == "Tier 1 — Smoke-Test / Plumbing Tier ($1,000)"
    assert t1k.reference_equity_usd == 1000.0
    assert t1k.max_concurrent_positions == 1
    assert t1k.max_position_pct == 0.95
    assert t1k.allow_fractional_shares is True
    assert t1k.risk_per_trade_pct == 0.020
    assert t1k.max_trades_per_week == 3
    assert t1k.min_order_notional_usd == 450.0
    assert t1k.edge_to_fee_multiple == 6.5
    assert t1k.enforce_swing_caps is False
    assert t1k.enable_index_hedge is False

    t3k = tiers["tier_3k"]
    assert t3k.label == "Tier 3k — Starter Swing ($3,000)"
    assert t3k.reference_equity_usd == 3000.0
    assert t3k.max_concurrent_positions == 3
    assert t3k.max_position_pct == 0.36
    assert t3k.max_single_equity_pct == 0.36
    assert t3k.max_sector_etf_pct == 0.36
    assert t3k.min_order_notional_usd == 450.0
    assert t3k.allow_fractional_shares is False
    assert t3k.risk_per_trade_pct == 0.015
    assert t3k.max_trades_per_week == 6
    assert t3k.edge_to_fee_multiple == 6.5
    assert t3k.enforce_swing_caps is True
    assert t3k.enable_index_hedge is False
    assert resolve_single_asset_cap_pct(t3k, "Technology") == 0.36

    t10k = tiers["tier_10k"]
    assert t10k.reference_equity_usd == 10000.0
    assert t10k.max_concurrent_positions == 3
    assert t10k.max_position_pct == 0.35
    assert t10k.max_single_equity_pct == 0.35
    assert t10k.max_sector_etf_pct == 0.35
    assert t10k.min_order_notional_usd == 1000.0
    assert t10k.allow_fractional_shares is False
    assert t10k.risk_per_trade_pct == 0.015
    assert t10k.max_daily_loss_pct == 0.020
    assert t10k.max_trades_per_day == 3
    assert t10k.max_trades_per_week == 6
    assert t10k.min_expected_move_pct == 0.012
    assert t10k.edge_to_fee_multiple == 6.5
    assert t10k.enable_scale_out is True
    assert t10k.min_scale_out_notional_usd == 1000.0
    assert t10k.max_sector_weight_pct == 0.70
    assert t10k.enforce_swing_caps is True
    assert t10k.enable_index_hedge is False
    # Explicitly verify tier_10k resolves to 35% single-asset cap without silent 25% clamping
    assert resolve_single_asset_cap_pct(t10k, "Technology") == 0.35

    t25k = tiers["tier_25k"]
    assert t25k.reference_equity_usd == 25000.0
    assert t25k.max_concurrent_positions == 4
    assert t25k.max_position_pct == 0.25
    assert t25k.max_single_equity_pct == 0.25
    assert t25k.max_sector_etf_pct == 0.35
    assert t25k.min_order_notional_usd == 2000.0
    assert t25k.allow_fractional_shares is False
    assert t25k.risk_per_trade_pct == 0.0125
    assert t25k.max_trades_per_week == 8
    assert t25k.edge_to_fee_multiple == 6.5
    assert t25k.enforce_swing_caps is True
    assert t25k.enable_index_hedge is False
    assert resolve_single_asset_cap_pct(t25k, "Technology") == 0.25

    t100k = tiers["tier_100k"]
    assert t100k.reference_equity_usd == 100000.0
    assert t100k.max_concurrent_positions == 5
    assert t100k.max_position_pct == 0.22
    assert t100k.max_single_equity_pct == 0.22
    assert t100k.max_sector_etf_pct == 0.35
    assert t100k.min_order_notional_usd == 4000.0
    assert t100k.allow_fractional_shares is False
    assert t100k.risk_per_trade_pct == 0.015
    assert t100k.max_daily_loss_pct == 0.018
    assert t100k.max_trades_per_day == 5
    assert t100k.max_trades_per_week == 5
    assert t100k.min_expected_move_pct == 0.012
    assert t100k.edge_to_fee_multiple == 6.5
    assert t100k.enable_scale_out is True
    assert t100k.min_scale_out_notional_usd == 2500.0
    assert t100k.enable_index_hedge is False
    assert t100k.max_sector_weight_pct == 0.40
    assert t100k.enforce_swing_caps is True
    assert resolve_single_asset_cap_pct(t100k, "Technology") == 0.22


def test_sqlite_legacy_columns_backward_compatible_load(tmp_path: Path) -> None:
    """
    Verifies StateStore opens and reads a pre-existing SQLite ledger populated with legacy
    Futu/intraday columns (`bars_held_15m`, `big_flow_score`, `insider_score`, `big_order_net_usd`)
    without migration errors or data loss.
    """
    db_path = tmp_path / "legacy_zy_quant.db"
    with sqlite3.connect(str(db_path)) as conn:
        conn.executescript(
            """
            CREATE TABLE positions (
                symbol TEXT PRIMARY KEY,
                sector TEXT NOT NULL,
                shares REAL NOT NULL,
                initial_shares REAL NOT NULL,
                entry_price REAL NOT NULL,
                entry_time TEXT NOT NULL,
                initial_stop REAL NOT NULL,
                current_stop REAL NOT NULL,
                highest_price REAL NOT NULL,
                risk_per_share REAL NOT NULL,
                bars_held_15m INTEGER NOT NULL DEFAULT 0,
                breakeven_armed INTEGER NOT NULL DEFAULT 0,
                scaled_out INTEGER NOT NULL DEFAULT 0,
                broker_stop_order_id TEXT,
                setup TEXT NOT NULL,
                metadata_json TEXT NOT NULL DEFAULT '{}'
            );

            CREATE TABLE watchlist_scores (
                symbol TEXT PRIMARY KEY,
                sector TEXT NOT NULL,
                price REAL NOT NULL,
                total_score REAL NOT NULL,
                passed_hard_filters INTEGER NOT NULL,
                filter_reason TEXT NOT NULL,
                etf_score REAL NOT NULL,
                inst_score REAL NOT NULL,
                stability_rs_score REAL NOT NULL,
                big_flow_score REAL NOT NULL,
                insider_score REAL NOT NULL,
                rs_vs_qqq REAL NOT NULL,
                big_order_net_usd REAL NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            """
            INSERT INTO positions(
                symbol, sector, shares, initial_shares, entry_price, entry_time,
                initial_stop, current_stop, highest_price, risk_per_share,
                bars_held_15m, breakeven_armed, scaled_out, broker_stop_order_id, setup, metadata_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "NVDA",
                "Semiconductors",
                10.0,
                10.0,
                145.0,
                "2026-10-15T19:45:00+00:00",
                136.0,
                138.0,
                152.0,
                9.0,
                12,
                0,
                0,
                "GTC-LEGACY-1",
                "VWAP_PULLBACK",
                "{}",
            ),
        )
        conn.execute(
            """
            INSERT INTO watchlist_scores(
                symbol, sector, price, total_score, passed_hard_filters, filter_reason,
                etf_score, inst_score, stability_rs_score, big_flow_score, insider_score,
                rs_vs_qqq, big_order_net_usd, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "MSFT",
                "Technology",
                435.0,
                81.5,
                1,
                "PASS",
                27.0,
                18.0,
                14.0,
                14.5,
                8.0,
                4.2,
                1250000.0,
                "2026-10-15T19:45:00+00:00",
            ),
        )

    store = StateStore(db_path)
    positions = store.get_positions()
    assert "NVDA" in positions
    nvda = positions["NVDA"]
    assert nvda.bars_held_15m == 12
    assert nvda.shares == 10.0
    assert nvda.broker_stop_order_id == "GTC-LEGACY-1"

    watchlist = store.get_watchlist_scores()
    assert len(watchlist) == 1
    row = watchlist[0]
    assert row["symbol"] == "MSFT"
    assert row["big_flow_score"] == 14.5
    assert row["insider_score"] == 8.0
    assert row["big_order_net_usd"] == 1250000.0


def test_universe_100_hygiene_and_candidate_pool_replacement() -> None:
    """
    Verifies tracked `config/universe_100.yaml` meets all institutional hygiene invariants
    (100 equities + 12 ETFs, CMG & BSX absent, max_per_sector <= 24, baseline_inst_pct >= 0.55)
    and verifies `rebalance_universe_with_buffer` replaces sub-$50 equities from the curated
    candidate pool while rejecting low institutional ownership (< 0.55).
    """
    settings = AppSettings.load()
    uni = settings.watchlist_cfg.universe
    equities = [u for u in uni if not u.sector.endswith("_ETF")]
    etfs = [u for u in uni if u.sector.endswith("_ETF")]

    assert len(uni) == 112
    assert len(equities) == 100
    assert len(etfs) == 12
    eq_syms = {u.symbol for u in equities}
    assert len(eq_syms) == 100
    assert "CMG" not in eq_syms
    assert "BSX" not in eq_syms

    sec_counts = Counter(u.sector for u in equities)
    assert max(sec_counts.values()) <= 24
    assert all(u.baseline_inst_pct >= 0.55 for u in equities)

    # Synthetic rebalance: evict sub-$50 CMG & BSX, reject <0.55 institutional ownership, promote candidate pool names
    seed_uni = [
        UniverseSecurity(symbol="MSFT", sector="Technology", cik="0000789019", etf_core_score=0.99, baseline_inst_pct=0.73),
        UniverseSecurity(symbol="CMG", sector="Consumer", cik="0001058090", etf_core_score=0.79, baseline_inst_pct=0.91),
        UniverseSecurity(symbol="BSX", sector="Healthcare", cik="0000885725", etf_core_score=0.80, baseline_inst_pct=0.89),
        UniverseSecurity(symbol="XLK", sector="Sector_ETF", cik="0001064641", etf_core_score=0.95, baseline_inst_pct=0.82),
    ]
    pool_by_sym = {c["symbol"]: c for c in LIQUID_US_EQUITY_CANDIDATES}
    metrics = [
        {"symbol": "MSFT", "sector": "Technology", "price": 420.0, "adv_60d_usd": 9_000_000_000.0},
        {"symbol": "CMG", "sector": "Consumer", "price": 37.5, "adv_60d_usd": 650_000_000.0, "baseline_inst_pct": 0.91},
        {"symbol": "BSX", "sector": "Healthcare", "price": 46.5, "adv_60d_usd": 750_000_000.0, "baseline_inst_pct": 0.89},
        {"symbol": "RETAIL", "sector": "Consumer", "price": 150.0, "adv_60d_usd": 5_000_000_000.0, "baseline_inst_pct": 0.42},
        {**pool_by_sym["GEV"], "price": 350.0, "adv_60d_usd": 2_200_000_000.0},
        {**pool_by_sym["PLTR"], "price": 95.0, "adv_60d_usd": 4_100_000_000.0},
    ]

    updated, summary = rebalance_universe_with_buffer(
        seed_uni,
        metrics,
        target_equities_count=3,
        min_institutional_pct=0.55,
    )
    updated_eq_syms = [u.symbol for u in updated if not u.sector.endswith("_ETF")]
    assert set(updated_eq_syms) == {"MSFT", "GEV", "PLTR"}
    assert summary.added == ["GEV", "PLTR"]
    assert summary.removed == ["BSX", "CMG"]
    assert any(u.symbol == "XLK" for u in updated)


def test_pit_universe_2021_2026_schedule_and_backtest_ingestion(tmp_path: Path) -> None:
    """
    Verifies tracked `config/pit_universe_2021_2026.csv` gates post-2021 IPOs/additions,
    includes 2021-2022 drawdown incumbents with true GICS sectors, remains backward-compatible
    with 3-column CSVs, and wires PIT-only symbols + sectors into `BacktestEngine`.
    """
    settings = AppSettings.load()
    pit_path = settings.root_dir / "config" / "pit_universe_2021_2026.csv"
    pit = PointInTimeUniverseFilter.from_csv(pit_path)
    assert pit.enabled is True

    # Post-2021 IPO/spin-off/inclusion gating
    assert pit.is_member_on("CEG", date(2022, 2, 1)) is False
    assert pit.is_member_on("CEG", date(2022, 2, 2)) is True
    assert pit.is_member_on("GEV", date(2024, 4, 1)) is False
    assert pit.is_member_on("GEV", date(2024, 4, 2)) is True
    assert pit.is_member_on("ARM", date(2023, 9, 13)) is False
    assert pit.is_member_on("ARM", date(2023, 9, 14)) is True
    assert pit.is_member_on("PLTR", date(2024, 9, 22)) is False
    assert pit.is_member_on("PLTR", date(2024, 9, 23)) is True

    # 2021-2022 incumbents active during 2021 bull & 2022 bear
    for inc in ("PYPL", "ZM", "DOCU", "NFLX", "MRNA", "SHOP", "ROKU", "ENPH", "ALGN", "ETSY", "OKTA", "TWLO"):
        assert pit.is_member_on(inc, date(2021, 6, 15)) is True
        assert pit.is_member_on(inc, date(2022, 6, 15)) is True

    # Delisted/removed-from-top-100 incumbents end at 2024-12-31 while PYPL/NFLX/SHOP remain open
    assert pit.is_member_on("ZM", date(2025, 1, 2)) is False
    assert pit.is_member_on("DOCU", date(2025, 1, 2)) is False
    assert pit.is_member_on("PYPL", date(2025, 6, 2)) is True

    # True GICS sectors exposed
    assert pit.get_sector("PYPL") == "Financials"
    assert pit.get_sector("MRNA") == "Healthcare"
    assert pit.get_sector("ENPH") == "Energy"
    assert pit.get_sector("ROKU") == "Communication"
    assert pit.get_sector("ETSY") == "Consumer"

    # Backward compatibility with legacy 3-column CSV (no `sector` header)
    legacy_csv = tmp_path / "legacy_pit.csv"
    legacy_csv.write_text("symbol,start_date,end_date\nPYPL,2021-01-01,\n", encoding="utf-8")
    legacy_pit = PointInTimeUniverseFilter.from_csv(legacy_csv)
    assert legacy_pit.all_symbols() == ["PYPL"]
    assert legacy_pit.get_sector("PYPL") is None

    # BacktestEngine._default_backtest_symbols merges PIT-only incumbents & excludes benchmarks/sweep
    cache = HistoricalBarCache(tmp_path / "pit_bt.db")
    adapter = AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache)
    bt = BacktestEngine(settings, adapter)
    default_syms = bt._default_backtest_symbols(True, pit)
    for pit_only in ("PYPL", "ZM", "DOCU", "MRNA", "ENPH"):
        assert pit_only in default_syms
    for excluded in ("QQQ", "SPY", "SGOV", "BIL"):
        assert excluded not in default_syms

    # Verify BacktestEngine preserves PIT CSV GICS sectors instead of defaulting to "Technology"
    small_pit_csv = tmp_path / "small_pit.csv"
    small_pit_csv.write_text(
        "symbol,start_date,end_date,sector\n"
        "PYPL,2018-01-01,,Financials\n"
        "MRNA,2018-01-01,,Healthcare\n"
        "ENPH,2018-01-01,,Energy\n",
        encoding="utf-8",
    )
    small_pit = PointInTimeUniverseFilter.from_csv(small_pit_csv)

    for sym in ("QQQ", "SPY", "PYPL", "MRNA", "ENPH"):
        cache.upsert_bars("1d", YahooMarketDataAdapter.generate_synthetic_bars(sym, "1d", days=160))

    captured_sectors: dict[str, str] = {}
    orig_rank = bt.swing_scorer.rank_swing_universe

    def _spy_rank(*args: Any, **kwargs: Any) -> List[Any]:
        uni_ov = kwargs.get("universe_override") or []
        for u in uni_ov:
            captured_sectors[u.symbol] = u.sector
        return orig_rank(*args, **kwargs)

    bt.swing_scorer.rank_swing_universe = _spy_rank  # type: ignore[method-assign]
    bt.run_swing(
        tier_key="tier_10k",
        symbols=["PYPL", "MRNA", "ENPH"],
        days=15,
        pit_filter=small_pit,
        clock_mode="1d",
    )
    assert captured_sectors.get("PYPL") == "Financials"
    assert captured_sectors.get("MRNA") == "Healthcare"
    assert captured_sectors.get("ENPH") == "Energy"


def _make_daily_bar(sym: str, d_val: date, open_px: float, high_px: float, low_px: float, close_px: float, vol: float) -> Bar:
    return Bar(
        symbol=sym,
        timestamp=datetime(d_val.year, d_val.month, d_val.day, 5, 0, 0, tzinfo=timezone.utc),
        open=round(open_px, 4),
        high=round(high_px, 4),
        low=round(low_px, 4),
        close=round(close_px, 4),
        volume=round(vol, 2),
    )


def _make_15m_session_bars(sym: str, d_val: date, open_px: float, high_px: float, low_px: float, close_px: float, day_vol: float) -> List[Bar]:
    """Builds 26 regular-session 15m bars (09:30..15:45 ET) with clean causal progression."""
    bars: List[Bar] = []
    n_bars = 26
    per_vol = day_vol / float(n_bars)
    for i in range(n_bars):
        total_mins = 9 * 60 + 30 + i * 15
        et_ts = datetime(d_val.year, d_val.month, d_val.day, total_mins // 60, total_mins % 60, tzinfo=ET_TZ)
        frac_s = i / float(n_bars)
        frac_e = (i + 1) / float(n_bars)
        o_p = open_px + (close_px - open_px) * frac_s
        c_p = open_px + (close_px - open_px) * frac_e
        h_p = max(o_p, c_p, high_px if i == 12 else max(o_p, c_p))
        l_p = min(o_p, c_p, low_px if i == 6 else min(o_p, c_p))
        bars.append(
            Bar(
                symbol=sym,
                timestamp=et_ts.astimezone(timezone.utc),
                open=round(o_p, 4),
                high=round(h_p, 4),
                low=round(l_p, 4),
                close=round(c_p, 4),
                volume=round(per_vol, 2),
            )
        )
    return bars


def _trading_days_series(start_d: date, count: int) -> List[date]:
    days: List[date] = [start_d]
    while len(days) < count:
        days.append(add_trading_days(days[-1], 1))
    return days


def test_historical_earnings_et_classification_and_store_resolution(tmp_path: Path) -> None:
    """
    Verifies ET timing classification (`BMO` / `AMC` / `UNKNOWN`, EST & EDT UTC conversion, naive ET),
    `HistoricalEarningsStore.from_json()` / `from_mapping()` dedupe & sorting, and independent
    concurrent `(upcoming, past)` resolution respecting `AMC` `T+1` reaction dates.
    """
    # Direct ET & naive classification
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 8, 0, tzinfo=ET_TZ)) == "BMO"
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 8, 0)) == "BMO"
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 9, 29, 59, tzinfo=ET_TZ)) == "BMO"
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 9, 30, tzinfo=ET_TZ)) == "UNKNOWN"
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 12, 0, tzinfo=ET_TZ)) == "UNKNOWN"
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 16, 0, tzinfo=ET_TZ)) == "AMC"
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 16, 5, tzinfo=ET_TZ)) == "AMC"

    # UTC -> ET across EST (winter, UTC-5) and EDT (summer, UTC-4)
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 13, 15, tzinfo=timezone.utc)) == "BMO"   # 08:15 EST
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 14, 30, tzinfo=timezone.utc)) == "UNKNOWN"  # 09:30 EST
    assert classify_earnings_timestamp_et(datetime(2025, 1, 15, 21, 5, tzinfo=timezone.utc)) == "AMC"    # 16:05 EST
    assert classify_earnings_timestamp_et(datetime(2025, 7, 15, 13, 15, tzinfo=timezone.utc)) == "BMO"   # 09:15 EDT
    assert classify_earnings_timestamp_et(datetime(2025, 7, 15, 13, 35, tzinfo=timezone.utc)) == "UNKNOWN"  # 09:35 EDT
    assert classify_earnings_timestamp_et(datetime(2025, 7, 15, 20, 5, tzinfo=timezone.utc)) == "AMC"    # 16:05 EDT

    # Missing JSON returns empty store safely
    empty_store = HistoricalEarningsStore.from_json(tmp_path / "does_not_exist.json")
    assert len(empty_store) == 0
    assert empty_store.resolve_for_date("NVDA", date(2025, 3, 1)) == (None, None)

    # JSON round-trip + dedupe (BMO/AMC beats UNKNOWN) + ascending sort
    json_path = tmp_path / "earnings.json"
    json_path.write_text(
        json.dumps(
            {
                "updated_at": "2026-12-24T00:00:00+00:00",
                "events_by_symbol": {
                    "nvda": [
                        {"date": "2025-05-28", "timing": "AMC"},
                        {"date": "2025-02-26", "timing": "UNKNOWN"},
                        {"date": "2025-02-26", "timing": "AMC"},
                    ],
                    "JPM": [
                        {"date": "2025-04-11", "timing": "BMO"},
                        {"date": "2025-07-15", "timing": "BMO"},
                    ],
                },
            }
        ),
        encoding="utf-8",
    )
    store = HistoricalEarningsStore.from_json(json_path)
    assert len(store) == 2

    # AMC reaction date semantics: NVDA reports 2025-02-26 AMC -> reaction day is 2025-02-27
    up_rep, past_rep = store.resolve_for_date("NVDA", date(2025, 2, 26))
    assert up_rep == EarningsEvent("NVDA", date(2025, 2, 26), "AMC")
    assert past_rep is None

    # On reaction day 2025-02-27, Q1 AMC has NOT completed its reaction yet -> past is still None, upcoming is Q2!
    up_react, past_react = store.resolve_for_date("NVDA", date(2025, 2, 27))
    assert up_react == EarningsEvent("NVDA", date(2025, 5, 28), "AMC")
    assert past_react is None

    # On 2025-02-28 (T+1 after reaction day), BOTH Q2 upcoming and Q1 past resolve concurrently!
    up_t2, past_t2 = store.resolve_for_date("NVDA", date(2025, 2, 28))
    assert up_t2 == EarningsEvent("NVDA", date(2025, 5, 28), "AMC")
    assert past_t2 == EarningsEvent("NVDA", date(2025, 2, 26), "AMC")

    # BMO reaction date semantics: JPM 2025-04-11 (Friday BMO) -> reaction day is 2025-04-11 -> past on Monday 2025-04-14
    up_jpm_d, past_jpm_d = store.resolve_for_date("JPM", date(2025, 4, 11))
    assert up_jpm_d == EarningsEvent("JPM", date(2025, 4, 11), "BMO")
    assert past_jpm_d is None
    up_jpm_next, past_jpm_next = store.resolve_for_date("JPM", date(2025, 4, 14))
    assert up_jpm_next == EarningsEvent("JPM", date(2025, 7, 15), "BMO")
    assert past_jpm_next == EarningsEvent("JPM", date(2025, 4, 11), "BMO")

    # Upcoming map helper & from_mapping compatibility (single Event & List[Event])
    up_map = store.resolve_upcoming_map(date(2025, 2, 28), symbols=["NVDA", "JPM", "MISSING"])
    assert up_map == {
        "NVDA": EarningsEvent("NVDA", date(2025, 5, 28), "AMC"),
        "JPM": EarningsEvent("JPM", date(2025, 4, 11), "BMO"),
    }
    legacy_store = HistoricalEarningsStore.from_mapping(
        {
            "NVDA": EarningsEvent("NVDA", date(2025, 5, 28), "AMC"),
            "MSFT": [
                EarningsEvent("MSFT", date(2025, 1, 29), "AMC"),
                EarningsEvent("MSFT", date(2025, 4, 30), "AMC"),
            ],
        }
    )
    assert legacy_store.resolve_for_date("MSFT", date(2025, 2, 3)) == (
        EarningsEvent("MSFT", date(2025, 4, 30), "AMC"),
        EarningsEvent("MSFT", date(2025, 1, 29), "AMC"),
    )


def test_historical_earnings_backtest_multi_quarter_and_sgov_loading(tmp_path: Path) -> None:
    """
    Verifies a single multi-quarter swing backtest handles independent `(upcoming, past)`
    resolution (including `AMC` `T+1` reaction date) alongside `DONCHIAN_20D_RS` entry,
    Q2 `+14d` blackout veto, and Q2 `BMO` `PRE_EARNINGS_CUSHION` exit without Q3 leakage,
    AND verifies `BacktestEngine` loads `SGOV` bars automatically into `batch_1d` when
    `cash_sweep.enabled` is true even when `symbols=None`.
    """
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = True
    settings.strategy_cfg.cash_sweep.symbol = "SGOV"

    days = _trading_days_series(date(2024, 1, 2), 140)
    q1_report_idx = 75       # Q1 AMC earnings day
    q1_react_idx = 76        # T+1 reaction gap-up day (> +3%)
    q1_pead_idx = 78         # T+2 post-reaction breakout above post-earnings high
    q2_report_idx = 96       # Q2 BMO earnings day (18td / ~25cd after Q1 PEAD) -> PRE_EARNINGS_CUSHION fires on idx 95 (T-1)
    q3_report_d = add_trading_days(days[-1], 40)

    qqq_bars: List[Bar] = []
    spy_bars: List[Bar] = []
    sgov_bars: List[Bar] = []
    nvda_bars: List[Bar] = []
    msft_bars: List[Bar] = []

    for i, d_val in enumerate(days):
        q_px = 400.0 + i * 0.45
        s_px = 470.0 + i * 0.40
        sg_px = 100.00 + i * 0.015
        qqq_bars.append(_make_daily_bar("QQQ", d_val, q_px - 0.5, q_px + 1.0, q_px - 1.0, q_px, 40_000_000))
        spy_bars.append(_make_daily_bar("SPY", d_val, s_px - 0.5, s_px + 1.0, s_px - 1.0, s_px, 55_000_000))
        sgov_bars.append(_make_daily_bar("SGOV", d_val, sg_px, sg_px + 0.02, sg_px - 0.01, sg_px, 5_000_000))

        # NVDA: steady Stage-2 climb, Q1 AMC gap-up on idx 76 (RVOL=1.0 so Donchian/VCP wait),
        # hold idx 77, PEAD breakout on idx 78 (RVOL>2x), then +0.5R drift into Q2 (clears TIME_BARRIER
        # >=0.25R while staying <1.0R so PRE_EARNINGS_CUSHION exits 100% on idx 95)
        if i <= q1_report_idx:
            base = 100.0 + i * 0.35
            nvda_bars.append(_make_daily_bar("NVDA", d_val, base - 0.3, base + 0.8, base - 0.8, base, 15_000_000))
        elif i == q1_react_idx:
            pre_c = nvda_bars[-1].close
            c_px = pre_c * 1.06
            nvda_bars.append(_make_daily_bar("NVDA", d_val, pre_c * 1.045, c_px + 0.6, pre_c * 1.04, c_px, 15_000_000))
        elif i == q1_react_idx + 1:
            react_bar = nvda_bars[-1]
            c_px = react_bar.close - 0.2
            nvda_bars.append(_make_daily_bar("NVDA", d_val, react_bar.close, react_bar.high - 0.1, react_bar.low + 0.4, c_px, 14_000_000))
        elif i == q1_pead_idx:
            react_bar = nvda_bars[q1_react_idx]
            c_px = react_bar.high + 1.5
            nvda_bars.append(_make_daily_bar("NVDA", d_val, react_bar.close, c_px + 0.5, react_bar.low + 0.8, c_px, 32_000_000))
        else:
            entry_ref = nvda_bars[q1_pead_idx].close
            drift = 0.15 * min(12, i - q1_pead_idx)
            c_px = entry_ref + drift
            nvda_bars.append(_make_daily_bar("NVDA", d_val, c_px - 0.15, c_px + 0.4, c_px - 0.4, c_px, 15_000_000))

        # MSFT: smooth uptrend with a breakout setup right inside Q2's +14d blackout window
        m_px = 350.0 + i * 0.45
        msft_bars.append(_make_daily_bar("MSFT", d_val, m_px - 0.3, m_px + 0.9, m_px - 0.9, m_px, 18_000_000))

    store = HistoricalEarningsStore(
        {
            "NVDA": [
                EarningsEvent("NVDA", days[q1_report_idx], "AMC"),
                EarningsEvent("NVDA", days[q2_report_idx], "BMO"),
                EarningsEvent("NVDA", q3_report_d, "AMC"),
            ],
            "MSFT": [
                EarningsEvent("MSFT", days[q2_report_idx], "BMO"),
            ],
        }
    )

    # Direct verification: independent `(upcoming, past)` resolution (respecting AMC T+1 reaction date)
    # and `DONCHIAN_20D_RS` signal on idx 78 while Q2 upcoming is concurrently present
    swing_eng = DailySwingSignalEngine(
        settings.strategy_cfg.entry, settings.strategy_cfg.regime, settings.strategy_cfg.swing
    )
    # On AMC reaction day (idx 76), past is still None; on idx 78, both Q2 upcoming & Q1 past resolve
    assert store.resolve_for_date("NVDA", days[q1_react_idx]) == (
        EarningsEvent("NVDA", days[q2_report_idx], "BMO"),
        None,
    )
    up_sig, past_sig = store.resolve_for_date("NVDA", days[q1_pead_idx])
    assert up_sig == EarningsEvent("NVDA", days[q2_report_idx], "BMO")
    assert past_sig == EarningsEvent("NVDA", days[q1_report_idx], "AMC")
    donchian_sig = swing_eng.evaluate_entry(
        symbol="NVDA",
        sector="Semiconductors",
        regime_light=RegimeLight.GREEN,
        watchlist_score=85.0,
        stock_daily_bars=nvda_bars,
        qqq_daily_bars=qqq_bars,
        as_of_date=days[q1_pead_idx],
        upcoming_earnings=up_sig,
        past_earnings=past_sig,
        include_completed_as_of=True,
    )
    assert donchian_sig is not None
    assert donchian_sig.setup == SetupType.DONCHIAN_20D_RS

    # Direct verification: inside Q2 +14d blackout (5 trading days before Q2), entry is vetoed
    blackout_d = days[q2_report_idx - 5]
    up_blk, past_blk = store.resolve_for_date("NVDA", blackout_d)
    assert up_blk == EarningsEvent("NVDA", days[q2_report_idx], "BMO")
    assert (
        swing_eng.evaluate_entry(
            symbol="NVDA",
            sector="Semiconductors",
            regime_light=RegimeLight.GREEN,
            watchlist_score=85.0,
            stock_daily_bars=nvda_bars,
            qqq_daily_bars=qqq_bars,
            as_of_date=blackout_d,
            upcoming_earnings=up_blk,
            past_earnings=past_blk,
            include_completed_as_of=True,
        )
        is None
    )

    # Full BacktestEngine run across Q1 -> Q2
    cache = HistoricalBarCache(tmp_path / "mq_bt.db")
    cache.upsert_bars("1d", qqq_bars + spy_bars + sgov_bars + nvda_bars + msft_bars)
    adapter = AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache)
    bt = BacktestEngine(settings, adapter)
    res = bt.run_swing(
        tier_key="tier_10k",
        symbols=["NVDA"],
        start_date=days[q1_report_idx].isoformat(),
        end_date=days[q2_report_idx + 5].isoformat(),
        clock_mode="1d",
        earnings_events=store,
    )
    donchian_trades = [t for t in res.trades if t["symbol"] == "NVDA" and t["setup"] == SetupType.DONCHIAN_20D_RS.value]
    assert len(donchian_trades) >= 1
    assert any(t["exit_reason"] == "PRE_EARNINGS_CUSHION" for t in donchian_trades)
    # Confirm Q2 blackout prevented re-entry in the 10 trading days preceding Q2 report date
    for t in res.trades:
        ent_d = date.fromisoformat(t["entry_time"][:10])
        assert not (days[q2_report_idx - 9] <= ent_d <= days[q2_report_idx])

    # Verify BacktestEngine loads SGOV bars into batch_1d automatically when symbols=None & cash_sweep.enabled=True
    requested_1d_syms: List[str] = []
    orig_get_bars = adapter.get_bars

    def _spy_get_bars(symbol: str, timeframe: str = "15m", days: int = 30, **kwargs: Any) -> List[Bar]:
        if timeframe == "1d":
            requested_1d_syms.append(symbol)
        return orig_get_bars(symbol, timeframe=timeframe, days=days, **kwargs)

    adapter.get_bars = _spy_get_bars  # type: ignore[method-assign]
    res_default = bt.run_swing(
        tier_key="tier_10k",
        symbols=None,
        start_date=days[80].isoformat(),
        end_date=days[95].isoformat(),
        clock_mode="1d",
        earnings_events=store,
    )
    assert "SGOV" in requested_1d_syms
    assert all(t["symbol"] != "SGOV" for t in res_default.trades)
    assert res_default.sweep_carry_usd != 0.0


def test_historical_earnings_poison_bar_zero_lookahead(tmp_path: Path) -> None:
    """
    Mandatory Poison-Bar Causality Regression Test:
    Mutating `session_day`'s 16:00 ET daily (`1d`) close to $0.01 must leave `hybrid_1545`
    backtest outputs, causal `evaluate_entry()`, and `HistoricalEarningsStore.resolve_for_date()`
    100% invariant.
    """
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = True
    settings.strategy_cfg.cash_sweep.symbol = "SGOV"

    days = _trading_days_series(date(2024, 6, 3), 85)
    q1_rep_idx = 78
    q1_react_idx = 79
    session_idx = 81  # T+2 PEAD breakout session_day in hybrid_1545
    session_day = days[session_idx]
    q2_rep_d = add_trading_days(session_day, 55)

    qqq_1d: List[Bar] = []
    spy_1d: List[Bar] = []
    sgov_1d: List[Bar] = []
    nvda_1d: List[Bar] = []
    bars_15m: List[Bar] = []

    for i, d_val in enumerate(days):
        q_px = 420.0 + i * 0.40
        s_px = 500.0 + i * 0.35
        sg_px = 100.10 + i * 0.015
        qqq_1d.append(_make_daily_bar("QQQ", d_val, q_px - 0.5, q_px + 1.0, q_px - 1.0, q_px, 40_000_000))
        spy_1d.append(_make_daily_bar("SPY", d_val, s_px - 0.5, s_px + 1.0, s_px - 1.0, s_px, 50_000_000))
        sgov_1d.append(_make_daily_bar("SGOV", d_val, sg_px, sg_px + 0.02, sg_px - 0.01, sg_px, 4_000_000))

        if i <= q1_rep_idx:
            base = 110.0 + i * 0.35
            nb = _make_daily_bar("NVDA", d_val, base - 0.3, base + 0.8, base - 0.8, base, 15_000_000)
        elif i == q1_react_idx:
            pre_c = nvda_1d[-1].close
            c_px = pre_c * 1.065
            nb = _make_daily_bar("NVDA", d_val, pre_c * 1.045, c_px + 0.6, pre_c * 1.04, c_px, 15_000_000)
        elif i == q1_react_idx + 1:
            rb = nvda_1d[-1]
            nb = _make_daily_bar("NVDA", d_val, rb.close, rb.high - 0.1, rb.low + 0.4, rb.close - 0.15, 14_000_000)
        elif i == session_idx:
            rb = nvda_1d[q1_react_idx]
            c_px = rb.high + 1.6
            nb = _make_daily_bar("NVDA", d_val, rb.close, c_px + 0.4, rb.low + 0.8, c_px, 34_000_000)
        else:
            prev_c = nvda_1d[-1].close
            nb = _make_daily_bar("NVDA", d_val, prev_c, prev_c + 1.0, prev_c - 0.4, prev_c + 0.6, 16_000_000)
        nvda_1d.append(nb)

        if i >= 75:
            bars_15m.extend(_make_15m_session_bars("QQQ", d_val, qqq_1d[-1].open, qqq_1d[-1].high, qqq_1d[-1].low, qqq_1d[-1].close, qqq_1d[-1].volume))
            bars_15m.extend(_make_15m_session_bars("SPY", d_val, spy_1d[-1].open, spy_1d[-1].high, spy_1d[-1].low, spy_1d[-1].close, spy_1d[-1].volume))
            bars_15m.extend(_make_15m_session_bars("SGOV", d_val, sgov_1d[-1].open, sgov_1d[-1].high, sgov_1d[-1].low, sgov_1d[-1].close, sgov_1d[-1].volume))
            bars_15m.extend(_make_15m_session_bars("NVDA", d_val, nb.open, nb.high, nb.low, nb.close, nb.volume))

    store = HistoricalEarningsStore(
        {
            "NVDA": [
                EarningsEvent("NVDA", days[q1_rep_idx], "AMC"),
                EarningsEvent("NVDA", q2_rep_d, "BMO"),
            ]
        }
    )

    # 1. Direct causal `evaluate_entry` poison-bar invariance on `session_day`
    dec_utc = datetime(session_day.year, session_day.month, session_day.day, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    nvda_partial = build_causal_partial_1d_bar(
        "NVDA", [b for b in bars_15m if b.symbol == "NVDA"], decision_ts_utc=dec_utc
    )
    qqq_partial = build_causal_partial_1d_bar(
        "QQQ", [b for b in bars_15m if b.symbol == "QQQ"], decision_ts_utc=dec_utc
    )
    assert nvda_partial is not None and qqq_partial is not None

    swing_eng = DailySwingSignalEngine(
        settings.strategy_cfg.entry, settings.strategy_cfg.regime, settings.strategy_cfg.swing
    )
    # Verify AMC T+1 reaction-date gating and independent (upcoming, past) resolution
    assert store.resolve_for_date("NVDA", days[q1_react_idx]) == (
        EarningsEvent("NVDA", q2_rep_d, "BMO"),
        None,
    )
    up_ev, past_ev = store.resolve_for_date("NVDA", session_day)
    assert up_ev == EarningsEvent("NVDA", q2_rep_d, "BMO")
    assert past_ev == EarningsEvent("NVDA", days[q1_rep_idx], "AMC")
    sig_clean = swing_eng.evaluate_entry(
        symbol="NVDA",
        sector="Semiconductors",
        regime_light=RegimeLight.GREEN,
        watchlist_score=85.0,
        stock_daily_bars=nvda_1d,
        qqq_daily_bars=qqq_1d,
        as_of_date=session_day,
        partial_today_bar=nvda_partial,
        qqq_partial_bar=qqq_partial,
        upcoming_earnings=up_ev,
        past_earnings=past_ev,
        include_completed_as_of=False,
    )
    assert sig_clean is not None
    assert sig_clean.setup == SetupType.DONCHIAN_20D_RS

    # Poison `session_day`'s 16:00 ET `1d` bar to $0.01 across NVDA, QQQ, SPY, SGOV
    def _poison_session_bar(series: List[Bar]) -> List[Bar]:
        out: List[Bar] = []
        for idx_b, b in enumerate(series):
            if idx_b == session_idx:
                out.append(Bar(b.symbol, b.timestamp, 0.01, 0.01, 0.01, 0.01, 1.0))
            else:
                out.append(b)
        return out

    nvda_1d_poison = _poison_session_bar(nvda_1d)
    qqq_1d_poison = _poison_session_bar(qqq_1d)
    spy_1d_poison = _poison_session_bar(spy_1d)
    sgov_1d_poison = _poison_session_bar(sgov_1d)

    sig_poison = swing_eng.evaluate_entry(
        symbol="NVDA",
        sector="Semiconductors",
        regime_light=RegimeLight.GREEN,
        watchlist_score=85.0,
        stock_daily_bars=nvda_1d_poison,
        qqq_daily_bars=qqq_1d_poison,
        as_of_date=session_day,
        partial_today_bar=nvda_partial,
        qqq_partial_bar=qqq_partial,
        upcoming_earnings=up_ev,
        past_earnings=past_ev,
        include_completed_as_of=False,
    )
    assert sig_poison == sig_clean
    assert store.resolve_for_date("NVDA", session_day) == (up_ev, past_ev)

    # 2. Full `hybrid_1545` BacktestEngine poison-bar invariance through `session_day`
    cache_clean = HistoricalBarCache(tmp_path / "poison_clean.db")
    cache_clean.upsert_bars("1d", qqq_1d + spy_1d + sgov_1d + nvda_1d)
    cache_clean.upsert_bars("15m", bars_15m)
    bt_clean = BacktestEngine(
        settings,
        AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache_clean),
    )
    res_clean = bt_clean.run_swing(
        tier_key="tier_10k",
        symbols=["NVDA"],
        start_date=days[76].isoformat(),
        end_date=session_day.isoformat(),
        clock_mode="hybrid_1545",
        earnings_events=store,
    )

    cache_poison = HistoricalBarCache(tmp_path / "poison_mutated.db")
    cache_poison.upsert_bars("1d", qqq_1d_poison + spy_1d_poison + sgov_1d_poison + nvda_1d_poison)
    cache_poison.upsert_bars("15m", bars_15m)
    bt_poison = BacktestEngine(
        settings,
        AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache_poison),
    )
    res_poison = bt_poison.run_swing(
        tier_key="tier_10k",
        symbols=["NVDA"],
        start_date=days[76].isoformat(),
        end_date=session_day.isoformat(),
        clock_mode="hybrid_1545",
        earnings_events=store,
    )

    assert res_poison.final_equity_usd == res_clean.final_equity_usd
    assert res_poison.net_pnl_usd == res_clean.net_pnl_usd
    assert res_poison.sweep_carry_usd == res_clean.sweep_carry_usd
    assert res_poison.trades == res_clean.trades
    assert res_poison.equity_curve == res_clean.equity_curve


def test_adaptive_vol_and_kaufman_er_edge_cases() -> None:
    """
    Verifies causal adaptive challenger math & edge cases:
      1. `compute_adaptive_vol_thresholds`: fallback on short history (< max(60, 2*vol_lookback)
         rolling samples), strict `yellow < red` ordering, calm < volatile quantile scaling,
         and clamping bounds `[14.0, 40.0]` / `[q80 + 4.0, 65.0]`.
      2. `compute_daily_efficiency_atr_mult`: short history -> `base_mult (4.0)`,
         straight-line trend `ER == 1.0 -> max_mult (5.0)`, oscillating chop `ER == 0.0 -> min_mult (3.0)`,
         flat constant series `path_sum == 0 -> base_mult (4.0)`.
      3. Default-off challenger wiring (`DailyRegimeDetector().use_adaptive_vol is False`)
         and `step_daily_position(..., chandelier_atr_mult_override=...)`.
    """
    # Default-off challenger wiring
    det = DailyRegimeDetector()
    assert det.use_adaptive_vol is False

    # Short history fallback: 79 closes -> 78 returns -> 59 rolling 20d vol samples (< 60)
    short_series = [100.0 + i * 0.2 for i in range(79)]
    assert compute_adaptive_vol_thresholds(short_series, fallback_yellow=27.5, fallback_red=37.5) == (27.5, 37.5)

    # Calm synthetic series (252 closes, ~0.2% alternating moves) vs volatile series (~2.5% moves + spike)
    calm_closes = [100.0]
    for i in range(1, 260):
        step = 0.0025 if i % 2 == 0 else -0.0018
        calm_closes.append(calm_closes[-1] * math.exp(step))

    vol_closes = [100.0]
    for i in range(1, 260):
        amp = 0.032 if i >= 215 else 0.015
        step = amp if i % 2 == 0 else -amp * 0.92
        vol_closes.append(vol_closes[-1] * math.exp(step))

    calm_y, calm_r = compute_adaptive_vol_thresholds(calm_closes)
    vol_y, vol_r = compute_adaptive_vol_thresholds(vol_closes)

    assert 14.0 <= calm_y <= 40.0
    assert calm_y + 4.0 <= calm_r <= 65.0
    assert 14.0 <= vol_y <= 40.0
    assert vol_y + 4.0 <= vol_r <= 65.0
    assert calm_y < calm_r
    assert vol_y < vol_r
    assert vol_y > calm_y
    assert vol_r > calm_r

    # Kaufman Efficiency Ratio edge cases
    assert compute_daily_efficiency_atr_mult([100.0] * 20) == 4.0  # len < lookback + 1 -> base_mult
    trend_closes = [100.0 + float(i) for i in range(25)]
    assert compute_daily_efficiency_atr_mult(trend_closes) == 5.0  # ER == 1.0 -> max_mult
    chop_closes = [100.0 + (5.0 if i % 2 == 1 else 0.0) for i in range(21)]  # closes[-1]==closes[-21]==100
    assert compute_daily_efficiency_atr_mult(chop_closes) == 3.0   # ER == 0.0 -> min_mult
    flat_closes = [100.0] * 25
    assert compute_daily_efficiency_atr_mult(flat_closes) == 4.0   # path_sum == 0 -> base_mult

    # Chandelier override hook in `step_daily_position`: default None uses fixed 4.0x, override > 0 replaces it
    settings = AppSettings.load()
    exit_eng = ScientificExitAndSizingEngine(settings.strategy_cfg.exit_models, SchwabZeroFeeModel())
    tier = settings.tiers_cfg.get_active("tier_10k")
    bar = _make_daily_bar("NVDA", date(2025, 3, 10), 116.0, 120.0, 115.0, 119.0, 20_000_000)

    def _mk_pos() -> OpenPosition:
        return OpenPosition(
            symbol="NVDA",
            sector="Semiconductors",
            shares=10.0,
            initial_shares=10.0,
            entry_price=100.0,
            entry_time=datetime(2025, 2, 20, 20, 45, tzinfo=timezone.utc),
            initial_stop=92.0,
            current_stop=100.5,
            highest_price=116.0,
            risk_per_share=8.0,
            breakeven_armed=True,
            setup=SetupType.VCP_PIVOT_BREAKOUT.value,
        )

    pos_default = _mk_pos()
    exit_eng.step_daily_position(pos_default, bar, atr_1d=2.0, tier=tier)
    # Fixed 4.0x: highest=120.0, 120.0 - 4.0*2.0 = 112.0 (> floor 100 + 0.55*20 = 111.0)
    assert pos_default.current_stop == 112.0

    pos_tight = _mk_pos()
    exit_eng.step_daily_position(pos_tight, bar, atr_1d=2.0, tier=tier, chandelier_atr_mult_override=3.0)
    # Override 3.0x: 120.0 - 3.0*2.0 = 114.0
    assert pos_tight.current_stop == 114.0


def test_ablation_allowed_setups_isolation() -> None:
    """
    Verifies `DailySwingSignalEngine` setup ablation hooks after G8 pruning:
      - `allowed_setups=None` or `{SetupType.DONCHIAN_20D_RS}` (or `["donchian_20d_rs"]`)
        emits `DONCHIAN_20D_RS`.
      - `allowed_setups` restricted to pruned setups (`VCP_PIVOT_BREAKOUT`, `DAILY_PULLBACK_EMA21`,
        `PEAD_CONTINUATION`) or `set()` emits `None`.
      - Per-call `evaluate_entry(..., allowed_setups=...)` overrides without mutating engine state.
    """
    settings = AppSettings.load()
    days = _trading_days_series(date(2024, 1, 2), 90)
    qqq_bars = [
        _make_daily_bar("QQQ", d_val, 400.0 + i * 0.25, 401.0 + i * 0.25, 399.0 + i * 0.25, 400.0 + i * 0.25, 40_000_000)
        for i, d_val in enumerate(days)
    ]

    # Build a synthetic DONCHIAN_20D_RS breakout on `days[-1]`:
    # Strong Stage-2 RS leader (rs_60 > +15%, rs_20 > +3%), closes below 135.5 for 20d then breaks to 138.6 on 2.5x RVOL.
    donchian_bars: List[Bar] = []
    for i, d_val in enumerate(days):
        if i <= 68:
            c = 100.0 + i * 0.45
            donchian_bars.append(_make_daily_bar("DONX", d_val, c - 0.3, c + 1.0, c - 1.0, c, 10_000_000))
        elif i <= 83:
            c = 132.0 + (0.6 if i % 2 == 0 else -0.6)
            donchian_bars.append(_make_daily_bar("DONX", d_val, c - 1.0, 136.0, 128.0, c, 10_000_000))
        elif i <= 88:
            c = 135.2
            donchian_bars.append(_make_daily_bar("DONX", d_val, 134.8, 135.8, 134.6, c, 8_000_000))
        else:
            donchian_bars.append(_make_daily_bar("DONX", d_val, 135.8, 139.0, 135.5, 138.6, 25_000_000))

    # 1. Default engine (allowed_setups=None) emits DONCHIAN_20D_RS
    eng_all = DailySwingSignalEngine(
        settings.strategy_cfg.entry, settings.strategy_cfg.regime, settings.strategy_cfg.swing
    )
    assert eng_all.allowed_setups is None
    sig_don = eng_all.evaluate_entry(
        symbol="DONX",
        sector="Technology",
        regime_light=RegimeLight.GREEN,
        watchlist_score=85.0,
        stock_daily_bars=donchian_bars,
        qqq_daily_bars=qqq_bars,
        as_of_date=days[-1],
        include_completed_as_of=True,
    )
    assert sig_don is not None and sig_don.setup == SetupType.DONCHIAN_20D_RS

    # 2. Explicit SetupType & string normalization for DONCHIAN_20D_RS
    eng_don_only = DailySwingSignalEngine(
        settings.strategy_cfg.entry,
        settings.strategy_cfg.regime,
        settings.strategy_cfg.swing,
        allowed_setups=["donchian_20d_rs"],
    )
    assert eng_don_only.allowed_setups == {SetupType.DONCHIAN_20D_RS}
    sig_don_iso = eng_don_only.evaluate_entry(
        symbol="DONX",
        sector="Technology",
        regime_light=RegimeLight.GREEN,
        watchlist_score=85.0,
        stock_daily_bars=donchian_bars,
        qqq_daily_bars=qqq_bars,
        as_of_date=days[-1],
        include_completed_as_of=True,
    )
    assert sig_don_iso is not None and sig_don_iso.setup == SetupType.DONCHIAN_20D_RS

    # 3. Pruned setups & empty set emit None
    for pruned in (
        {SetupType.VCP_PIVOT_BREAKOUT},
        {SetupType.DAILY_PULLBACK_EMA21},
        {SetupType.PEAD_CONTINUATION},
        set(),
    ):
        eng_pruned = DailySwingSignalEngine(
            settings.strategy_cfg.entry,
            settings.strategy_cfg.regime,
            settings.strategy_cfg.swing,
            allowed_setups=pruned,
        )
        assert (
            eng_pruned.evaluate_entry(
                symbol="DONX",
                sector="Technology",
                regime_light=RegimeLight.GREEN,
                watchlist_score=85.0,
                stock_daily_bars=donchian_bars,
                qqq_daily_bars=qqq_bars,
                as_of_date=days[-1],
                include_completed_as_of=True,
            )
            is None
        )

    # 4. Per-call override on `eng_all` blocks DONCHIAN_20D_RS without mutating `eng_all.allowed_setups`
    assert (
        eng_all.evaluate_entry(
            symbol="DONX",
            sector="Technology",
            regime_light=RegimeLight.GREEN,
            watchlist_score=85.0,
            stock_daily_bars=donchian_bars,
            qqq_daily_bars=qqq_bars,
            as_of_date=days[-1],
            include_completed_as_of=True,
            allowed_setups=set(),
        )
        is None
    )
    assert eng_all.allowed_setups is None


def test_g8_production_verdict_donchian_only_and_fixed_baselines(monkeypatch: Any) -> None:
    """
    Explicitly locks the empirical 2021-2026 G8 ablation & challenger verdict:
      1. `DailySwingSignalEngine` emits `DONCHIAN_20D_RS` and NEVER emits pruned
         `VCP_PIVOT_BREAKOUT`, `DAILY_PULLBACK_EMA21`, or `PEAD_CONTINUATION`.
      2. `DailyRegimeDetector().use_adaptive_vol is False` (fixed SMA50/SMA200 + Breadth + fixed vol).
      3. `ScientificExitAndSizingEngine` defaults to fixed `4.0x 1d ATR` Chandelier
         (`chandelier_atr_1d_multiplier == 4.0`, zero live calls to `adaptive.py`).
      4. `ControlCenterApplication.get_strategy_summary()["entry_setups"]` lists only `DONCHIAN_20D_RS`.
    """
    from zy_quant.strategy import adaptive as adaptive_mod
    from zy_quant.web.app import ctx as web_ctx

    settings = AppSettings.load()
    days = _trading_days_series(date(2024, 1, 2), 90)
    # Fast benchmark so pure VCP / EMA21-pullback / PEAD tapes have rs_60 < 0.06 (cannot qualify for DONCHIAN_20D_RS)
    qqq_fast = [
        _make_daily_bar("QQQ", d_val, 380.0 + i * 1.90, 381.0 + i * 1.90, 379.0 + i * 1.90, 380.0 + i * 1.90, 40_000_000)
        for i, d_val in enumerate(days)
    ]
    # Slow benchmark so DONCHIAN_20D_RS leader clears rs_60 >= 0.06 & rs_20 >= 0.02
    qqq_slow = [
        _make_daily_bar("QQQ", d_val, 400.0 + i * 0.25, 401.0 + i * 0.25, 399.0 + i * 0.25, 400.0 + i * 0.25, 40_000_000)
        for i, d_val in enumerate(days)
    ]

    # Tape A: VCP contraction + 20d pivot breakout (rs_60 < 6% vs qqq_fast, rs_60 > 15% vs qqq_slow)
    vcp_bars: List[Bar] = []
    for i, d_val in enumerate(days):
        if i <= 68:
            c = 100.0 + i * 0.45
            vcp_bars.append(_make_daily_bar("VCPX", d_val, c - 0.3, c + 1.0, c - 1.0, c, 10_000_000))
        elif i <= 83:
            c = 132.0 + (0.6 if i % 2 == 0 else -0.6)
            vcp_bars.append(_make_daily_bar("VCPX", d_val, c - 1.0, 136.0, 128.0, c, 10_000_000))
        elif i <= 88:
            vcp_bars.append(_make_daily_bar("VCPX", d_val, 134.8, 135.8, 134.6, 135.2, 8_000_000))
        else:
            vcp_bars.append(_make_daily_bar("VCPX", d_val, 135.8, 139.0, 135.5, 138.6, 25_000_000))

    # Tape B: Daily EMA21 pullback & reclaim (never breaks 20d closing high -> strictly DAILY_PULLBACK_EMA21)
    pb_bars: List[Bar] = []
    for i, d_val in enumerate(days):
        if i <= 85:
            c = 100.0 + i * 0.45
            pb_bars.append(_make_daily_bar("PBX", d_val, c - 0.3, c + 1.0, c - 1.0, c, 12_000_000))
        elif i in (86, 87):
            c = pb_bars[-1].close - 1.0
            pb_bars.append(_make_daily_bar("PBX", d_val, c + 0.5, c + 0.8, c - 0.5, c, 8_000_000))
        elif i == 88:
            c = pb_bars[-1].close - 1.5
            pb_bars.append(_make_daily_bar("PBX", d_val, c + 0.4, c + 0.6, c - 1.2, c, 7_000_000))
        else:
            prev_b = pb_bars[-1]
            c = prev_b.high + 0.9
            pb_bars.append(_make_daily_bar("PBX", d_val, prev_b.close, c + 0.3, prev_b.close - 0.2, c, 14_000_000))

    # Tape C: AMC PEAD continuation (rs_60 < 6% vs qqq_fast)
    pead_bars: List[Bar] = []
    for i, d_val in enumerate(days):
        if i <= 86:
            c = 100.0 + i * 0.35
            pead_bars.append(_make_daily_bar("PEADX", d_val, c - 0.3, c + 0.8, c - 0.8, c, 12_000_000))
        elif i == 87:
            pre_c = pead_bars[-1].close
            c = pre_c * 1.06
            pead_bars.append(_make_daily_bar("PEADX", d_val, pre_c * 1.04, c + 0.5, pre_c * 1.035, c, 12_000_000))
        elif i == 88:
            rb = pead_bars[-1]
            pead_bars.append(_make_daily_bar("PEADX", d_val, rb.close, rb.high - 0.1, rb.low + 0.3, rb.close - 0.1, 11_000_000))
        else:
            rb = pead_bars[87]
            c = rb.high + 1.5
            pead_bars.append(_make_daily_bar("PEADX", d_val, rb.close, c + 0.4, rb.low + 0.6, c, 26_000_000))

    eng = DailySwingSignalEngine(
        settings.strategy_cfg.entry, settings.strategy_cfg.regime, settings.strategy_cfg.swing
    )

    # 1. Retained DONCHIAN_20D_RS fires; pruned VCP / EMA21 Pullback / PEAD NEVER fire
    sig_ok = eng.evaluate_entry(
        "VCPX", "Technology", RegimeLight.GREEN, 85.0, vcp_bars, qqq_slow,
        as_of_date=days[-1], include_completed_as_of=True,
    )
    assert sig_ok is not None and sig_ok.setup == SetupType.DONCHIAN_20D_RS

    assert eng.evaluate_entry(
        "VCPX", "Technology", RegimeLight.GREEN, 85.0, vcp_bars, qqq_fast,
        as_of_date=days[-1], include_completed_as_of=True,
    ) is None
    assert eng.evaluate_entry(
        "PBX", "Technology", RegimeLight.GREEN, 85.0, pb_bars, qqq_slow,
        as_of_date=days[-1], include_completed_as_of=True,
    ) is None
    assert eng.evaluate_entry(
        "PEADX", "Semiconductors", RegimeLight.GREEN, 85.0, pead_bars, qqq_fast,
        as_of_date=days[-1], past_earnings=EarningsEvent("PEADX", days[86], "AMC"),
        include_completed_as_of=True,
    ) is None

    # 2 & 3. Fixed regime baseline (`use_adaptive_vol is False`) + fixed `4.0x 1d ATR` Chandelier + zero live calls to `adaptive.py`
    def _forbid_adaptive(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("adaptive.py must NOT be called under production default baselines")

    monkeypatch.setattr(adaptive_mod, "compute_adaptive_vol_thresholds", _forbid_adaptive)
    monkeypatch.setattr(adaptive_mod, "compute_daily_efficiency_atr_mult", _forbid_adaptive)

    det = DailyRegimeDetector(settings.strategy_cfg.regime, settings.strategy_cfg.swing)
    assert det.use_adaptive_vol is False
    assert eng.regime_detector.use_adaptive_vol is False
    snap = eng.evaluate_regime(
        qqq_daily=qqq_slow,
        spy_daily=qqq_slow,
        universe_daily={"VCPX": vcp_bars},
        as_of_date=days[-1],
        include_completed_as_of=True,
    )
    assert snap.light in (RegimeLight.GREEN, RegimeLight.YELLOW, RegimeLight.RED)

    exit_eng = ScientificExitAndSizingEngine(settings.strategy_cfg.exit_models, SchwabZeroFeeModel())
    assert exit_eng.cfg.chandelier_atr_1d_multiplier == 4.0
    pos = OpenPosition(
        symbol="NVDA",
        sector="Semiconductors",
        shares=10.0,
        initial_shares=10.0,
        entry_price=100.0,
        entry_time=datetime(2025, 2, 20, 20, 45, tzinfo=timezone.utc),
        initial_stop=92.0,
        current_stop=100.5,
        highest_price=116.0,
        risk_per_share=8.0,
        breakeven_armed=True,
        setup=SetupType.DONCHIAN_20D_RS.value,
    )
    tier_25k = settings.tiers_cfg.get_active("tier_25k")
    exit_eng.step_daily_position(
        pos,
        _make_daily_bar("NVDA", date(2025, 3, 10), 116.0, 120.0, 115.0, 119.0, 20_000_000),
        atr_1d=2.0,
        tier=tier_25k,
    )
    assert pos.current_stop == 112.0  # Fixed 4.0x 1d ATR: 120.0 - 4.0 * 2.0 = 112.0

    # 4. ControlCenterApplication strategy summary exposes only the retained DONCHIAN_20D_RS setup
    summary = web_ctx.get_strategy_summary()
    assert summary["entry_setups"] == [
        "Donchian 20d RS Leader (DONCHIAN_20D_RS — G8 2021-2026 Verified)",
    ]


def test_adaptive_challengers_poison_bar_zero_lookahead(tmp_path: Path) -> None:
    """
    Mandatory Poison-Bar Causality Regression Test for Adaptive Challengers:
    Mutating `session_day`'s 16:00 ET `1d` close to `$0.01` leaves both:
      1. `DailyRegimeDetector(..., use_adaptive_vol=True).evaluate_daily(..., include_completed_as_of=False)`
      2. `BacktestEngine.run_swing(..., clock_mode="hybrid_1545", use_adaptive_vol=True, use_adaptive_chandelier=True)`
    100% invariant (zero look-ahead), while leaving `BacktestEngine.swing_engine` unmutated.
    """
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = False

    # 120 trading days ensures >= 95 rolling 20d vol samples (well above the 60-sample fallback)
    days = _trading_days_series(date(2024, 1, 2), 120)
    breakout_idx = 110
    session_idx = 118
    session_day = days[session_idx]

    qqq_1d: List[Bar] = []
    spy_1d: List[Bar] = []
    nvda_1d: List[Bar] = []
    bars_15m: List[Bar] = []

    q_px = 400.0
    s_px = 475.0
    for i, d_val in enumerate(days):
        # Mild deterministic variation so rolling 20d vol spans non-degenerate quantiles
        q_step = (0.0045 if i % 3 == 0 else -0.0012) + (0.0015 if i % 7 == 0 else 0.0)
        q_px *= math.exp(q_step)
        s_px *= math.exp(q_step * 0.85)
        qqq_1d.append(_make_daily_bar("QQQ", d_val, q_px - 0.5, q_px + 1.2, q_px - 1.2, q_px, 40_000_000))
        spy_1d.append(_make_daily_bar("SPY", d_val, s_px - 0.5, s_px + 1.2, s_px - 1.2, s_px, 50_000_000))

        # NVDA: Stage-2 climb -> VCP breakout on idx 110 -> strong rally past +1.5R through session_idx
        # so an open position exists with `breakeven_armed=True` and adaptive Chandelier executes on `session_day`
        if i <= 90:
            c = 100.0 + i * 0.45
            nb = _make_daily_bar("NVDA", d_val, c - 0.3, c + 1.0, c - 1.0, c, 15_000_000)
        elif i <= 104:
            c = 141.0 + (0.5 if i % 2 == 0 else -0.5)
            nb = _make_daily_bar("NVDA", d_val, c - 0.8, 145.0, 137.0, c, 15_000_000)
        elif i < breakout_idx:
            nb = _make_daily_bar("NVDA", d_val, 144.0, 144.9, 143.7, 144.4, 11_000_000)
        elif i == breakout_idx:
            nb = _make_daily_bar("NVDA", d_val, 144.8, 148.5, 144.6, 148.0, 35_000_000)
        else:
            prev_c = nvda_1d[-1].close
            c = prev_c + 2.8
            nb = _make_daily_bar("NVDA", d_val, prev_c + 0.3, c + 0.8, prev_c - 0.2, c, 18_000_000)
        nvda_1d.append(nb)

        if i >= 106:
            bars_15m.extend(_make_15m_session_bars("QQQ", d_val, qqq_1d[-1].open, qqq_1d[-1].high, qqq_1d[-1].low, qqq_1d[-1].close, qqq_1d[-1].volume))
            bars_15m.extend(_make_15m_session_bars("SPY", d_val, spy_1d[-1].open, spy_1d[-1].high, spy_1d[-1].low, spy_1d[-1].close, spy_1d[-1].volume))
            bars_15m.extend(_make_15m_session_bars("NVDA", d_val, nb.open, nb.high, nb.low, nb.close, nb.volume))

    def _poison_session(series: List[Bar]) -> List[Bar]:
        return [
            Bar(b.symbol, b.timestamp, 0.01, 0.01, 0.01, 0.01, 1.0) if idx_b == session_idx else b
            for idx_b, b in enumerate(series)
        ]

    qqq_1d_poison = _poison_session(qqq_1d)
    spy_1d_poison = _poison_session(spy_1d)
    nvda_1d_poison = _poison_session(nvda_1d)

    # 1. Direct `DailyRegimeDetector(..., use_adaptive_vol=True)` poison-bar invariance
    dec_utc = datetime(session_day.year, session_day.month, session_day.day, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    qqq_partial = build_causal_partial_1d_bar("QQQ", [b for b in bars_15m if b.symbol == "QQQ"], decision_ts_utc=dec_utc)
    spy_partial = build_causal_partial_1d_bar("SPY", [b for b in bars_15m if b.symbol == "SPY"], decision_ts_utc=dec_utc)
    nvda_partial = build_causal_partial_1d_bar("NVDA", [b for b in bars_15m if b.symbol == "NVDA"], decision_ts_utc=dec_utc)
    assert qqq_partial is not None and spy_partial is not None and nvda_partial is not None

    det_adapt = DailyRegimeDetector(
        settings.strategy_cfg.regime, settings.strategy_cfg.swing, use_adaptive_vol=True
    )
    snap_clean = det_adapt.evaluate_daily(
        qqq_daily=qqq_1d,
        spy_daily=spy_1d,
        universe_daily={"NVDA": nvda_1d},
        as_of_date=session_day,
        qqq_partial_bar=qqq_partial,
        spy_partial_bar=spy_partial,
        universe_partial_bars={"NVDA": nvda_partial},
        include_completed_as_of=False,
    )
    snap_poison = det_adapt.evaluate_daily(
        qqq_daily=qqq_1d_poison,
        spy_daily=spy_1d_poison,
        universe_daily={"NVDA": nvda_1d_poison},
        as_of_date=session_day,
        qqq_partial_bar=qqq_partial,
        spy_partial_bar=spy_partial,
        universe_partial_bars={"NVDA": nvda_partial},
        include_completed_as_of=False,
    )
    assert snap_poison.light == snap_clean.light
    assert snap_poison.vix_level == snap_clean.vix_level
    assert snap_poison.qqq_price == snap_clean.qqq_price
    assert snap_poison.qqq_sma50 == snap_clean.qqq_sma50
    assert snap_poison.qqq_sma200 == snap_clean.qqq_sma200
    assert snap_poison.breadth_above_sma50_pct == snap_clean.breadth_above_sma50_pct

    # 2. Full `hybrid_1545` BacktestEngine poison-bar invariance with BOTH challengers active
    cache_clean = HistoricalBarCache(tmp_path / "adapt_poison_clean.db")
    cache_clean.upsert_bars("1d", qqq_1d + spy_1d + nvda_1d)
    cache_clean.upsert_bars("15m", bars_15m)
    bt_clean = BacktestEngine(
        settings,
        AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache_clean),
    )
    res_clean = bt_clean.run_swing(
        tier_key="tier_10k",
        symbols=["NVDA"],
        start_date=days[108].isoformat(),
        end_date=session_day.isoformat(),
        clock_mode="hybrid_1545",
        use_adaptive_vol=True,
        use_adaptive_chandelier=True,
    )
    # Confirm BacktestEngine never mutates swing_engine persistently across runs
    assert bt_clean.swing_engine.allowed_setups is None
    assert bt_clean.swing_engine.regime_detector.use_adaptive_vol is False
    # Confirm a real position was opened and appreciated cleanly through session_day
    assert res_clean.net_pnl_usd > 0.0

    cache_poison = HistoricalBarCache(tmp_path / "adapt_poison_mutated.db")
    cache_poison.upsert_bars("1d", qqq_1d_poison + spy_1d_poison + nvda_1d_poison)
    cache_poison.upsert_bars("15m", bars_15m)
    bt_poison = BacktestEngine(
        settings,
        AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache_poison),
    )
    res_poison = bt_poison.run_swing(
        tier_key="tier_10k",
        symbols=["NVDA"],
        start_date=days[108].isoformat(),
        end_date=session_day.isoformat(),
        clock_mode="hybrid_1545",
        use_adaptive_vol=True,
        use_adaptive_chandelier=True,
    )

    assert res_poison.final_equity_usd == res_clean.final_equity_usd
    assert res_poison.net_pnl_usd == res_clean.net_pnl_usd
    assert res_poison.trades == res_clean.trades
    assert res_poison.equity_curve == res_clean.equity_curve


def test_drawdown_xray_top5_and_unrecovered_trailing_dd() -> None:
    """
    Verifies `compute_drawdown_xray`:
      - Detects all 6 drawdown episodes, ranks Top 5 strictly by depth descending,
      - Preserves exact peak/trough/recovery ISO dates & depths,
      - Closes an unrecovered end-of-window trailing drawdown with `recovery_date=None`
        and `underwater_trading_days = (n - 1) - peak_idx`,
      - Reports exact `max_underwater_trading_days`, and handles empty/flat curves cleanly.
    """
    # Empty & monotonic rising curves
    assert compute_drawdown_xray([]) == {
        "top_5_episodes": [],
        "max_underwater_trading_days": 0,
        "total_episodes": 0,
    }
    rising = [
        {"date": "2024-01-02", "equity_usd": 100.0},
        {"date": "2024-01-03", "equity_usd": 105.0},
        {"date": "2024-01-04", "equity_usd": 110.0},
    ]
    assert compute_drawdown_xray(rising) == {
        "top_5_episodes": [],
        "max_underwater_trading_days": 0,
        "total_episodes": 0,
    }

    # Build 6 distinct drawdown episodes: 5 recovered + 1 unrecovered trailing episode
    # Ep1: 100 -> 96 (-4.0%), recovered idx 2 (uw=2)
    # Ep2: 100 -> 90 (-10.0%), recovered idx 5 (uw=3)
    # Ep3: 105 -> 99.75 (-5.0%), recovered idx 7 (uw=2)
    # Ep4: 110 -> 108.9 (-1.0%, ranked #6 -> excluded from Top 5), recovered idx 9 (uw=2)
    # Ep5: 120 -> 96 (-20.0%, deepest), recovered idx 14 (uw=5)
    # Ep6: 125 -> 100 (-20.0%? let's make -16.0% -> 105) unrecovered trailing from peak idx 15 to idx 21 (uw = 21 - 15 = 6, max_uw!)
    equities = [
        100.0,  # 0  peak Ep1
        96.0,   # 1  trough Ep1 (-4%)
        100.0,  # 2  recover Ep1, peak Ep2
        94.0,   # 3
        90.0,   # 4  trough Ep2 (-10%)
        105.0,  # 5  recover Ep2, peak Ep3
        99.75,  # 6  trough Ep3 (-5%)
        110.0,  # 7  recover Ep3, peak Ep4
        108.9,  # 8  trough Ep4 (-1%)
        120.0,  # 9  recover Ep4, peak Ep5
        112.0,  # 10
        102.0,  # 11
        96.0,   # 12 trough Ep5 (-20%)
        108.0,  # 13
        125.0,  # 14 recover Ep5 (uw=14-9=5), peak Ep6
        120.0,  # 15
        115.0,  # 16
        105.0,  # 17 trough Ep6 (-16%)
        110.0,  # 18
        112.0,  # 19
        118.0,  # 20 (n=21 -> last idx=20, uw=20-14=6)
    ]
    days = _trading_days_series(date(2024, 1, 2), len(equities))
    curve = [
        {"timestamp": f"{d.isoformat()}T20:45:00+00:00", "date": d.isoformat(), "equity_usd": eq}
        for d, eq in zip(days, equities)
    ]

    xray = compute_drawdown_xray(curve, daily_equity_exact=equities)
    assert xray["total_episodes"] == 6
    assert xray["max_underwater_trading_days"] == 6
    top5 = xray["top_5_episodes"]
    assert len(top5) == 5

    # Ranked by depth descending: -20%, -16% (unrecovered), -10%, -5%, -4% (-1% excluded)
    assert [ep["depth_pct"] for ep in top5] == [20.0, 16.0, 10.0, 5.0, 4.0]

    # Deepest recovered episode (Ep5)
    assert top5[0] == {
        "peak_date": days[9].isoformat(),
        "trough_date": days[12].isoformat(),
        "recovery_date": days[14].isoformat(),
        "depth_pct": 20.0,
        "underwater_trading_days": 5,
    }

    # Unrecovered trailing episode (Ep6)
    assert top5[1] == {
        "peak_date": days[14].isoformat(),
        "trough_date": days[17].isoformat(),
        "recovery_date": None,
        "depth_pct": 16.0,
        "underwater_trading_days": (len(equities) - 1) - 14,
    }


def _build_multi_asset_swing_bars(
    start_d: date = date(2024, 1, 2),
    n_days: int = 135,
    day0_gap_idx: int | None = None,
) -> tuple[List[date], dict[str, List[Bar]]]:
    """
    Deterministic multi-asset daily series (`QQQ`, `SPY`, `SGOV`, `NVDA`, `MSFT`) that produces
    clean Stage-2 VCP/Donchian entries, exits (trailing/hard stop), and `SGOV` cash-sweep carry.
    """
    days = _trading_days_series(start_d, n_days)
    qqq: List[Bar] = []
    spy: List[Bar] = []
    sgov: List[Bar] = []
    nvda: List[Bar] = []
    msft: List[Bar] = []

    q_px = 400.0
    s_px = 470.0
    for i, d_val in enumerate(days):
        q_prev = q_px
        s_prev = s_px
        q_px = q_px + (0.55 if i % 3 != 0 else -0.15)
        s_px = s_px + (0.45 if i % 3 != 0 else -0.12)
        q_open = q_prev + (12.0 if (day0_gap_idx is not None and i == day0_gap_idx) else -0.3)
        s_open = s_prev + (14.0 if (day0_gap_idx is not None and i == day0_gap_idx) else -0.25)
        if day0_gap_idx is not None and i == day0_gap_idx:
            q_px = q_open + 1.5
            s_px = s_open + 1.5
        qqq.append(_make_daily_bar("QQQ", d_val, q_open, max(q_open, q_px) + 0.8, min(q_open, q_px) - 0.8, q_px, 40_000_000))
        spy.append(_make_daily_bar("SPY", d_val, s_open, max(s_open, s_px) + 0.8, min(s_open, s_px) - 0.8, s_px, 50_000_000))
        sg_px = 100.00 + i * 0.015
        sgov.append(_make_daily_bar("SGOV", d_val, sg_px, sg_px + 0.02, sg_px - 0.01, sg_px, 5_000_000))

        # NVDA: Stage-2 climb -> VCP contraction idx 78..82 -> breakout idx 83 -> rally -> sharp stop-out idx 104
        if i <= 65:
            c = 100.0 + i * 0.45
            nvda.append(_make_daily_bar("NVDA", d_val, c - 0.3, c + 1.0, c - 1.0, c, 15_000_000))
        elif i <= 77:
            c = 130.0 + (0.7 if i % 2 == 0 else -0.7)
            nvda.append(_make_daily_bar("NVDA", d_val, c - 0.8, 134.0, 126.0, c, 14_000_000))
        elif i <= 82:
            nvda.append(_make_daily_bar("NVDA", d_val, 133.2, 134.0, 132.9, 133.6, 10_000_000))
        elif i == 83:
            nvda.append(_make_daily_bar("NVDA", d_val, 134.0, 137.5, 133.8, 137.0, 34_000_000))
        elif i <= 102:
            prev_c = nvda[-1].close
            step = 1.6 if i % 3 != 0 else -0.4
            c = prev_c + step
            nvda.append(_make_daily_bar("NVDA", d_val, prev_c + 0.1, max(prev_c, c) + 0.7, min(prev_c, c) - 0.5, c, 18_000_000))
        elif i == 103:
            prev_c = nvda[-1].close
            c = prev_c * 0.84
            nvda.append(_make_daily_bar("NVDA", d_val, prev_c * 0.88, prev_c * 0.89, c - 0.5, c, 45_000_000))
        else:
            prev_c = nvda[-1].close
            c = prev_c + 0.3
            nvda.append(_make_daily_bar("NVDA", d_val, prev_c, c + 0.5, prev_c - 0.4, c, 15_000_000))

        # MSFT: Stage-2 climb -> VCP contraction idx 88..92 -> breakout idx 93 -> rally through end
        if i <= 75:
            c = 320.0 + i * 0.50
            msft.append(_make_daily_bar("MSFT", d_val, c - 0.4, c + 1.1, c - 1.1, c, 18_000_000))
        elif i <= 87:
            c = 358.0 + (0.9 if i % 2 == 0 else -0.9)
            msft.append(_make_daily_bar("MSFT", d_val, c - 1.0, 363.0, 353.0, c, 17_000_000))
        elif i <= 92:
            msft.append(_make_daily_bar("MSFT", d_val, 362.0, 362.9, 361.5, 362.4, 12_000_000))
        elif i == 93:
            msft.append(_make_daily_bar("MSFT", d_val, 363.0, 368.5, 362.8, 367.8, 42_000_000))
        else:
            prev_c = msft[-1].close
            step = 1.4 if i % 4 != 0 else -0.8
            c = prev_c + step
            msft.append(_make_daily_bar("MSFT", d_val, prev_c + 0.2, max(prev_c, c) + 0.9, min(prev_c, c) - 0.8, c, 19_000_000))

    return days, {"QQQ": qqq, "SPY": spy, "SGOV": sgov, "NVDA": nvda, "MSFT": msft}


def test_holding_volatility_euler_reconciliation_and_flat_zero(tmp_path: Path) -> None:
    """
    Verifies Euler covariance volatility decomposition:
      1. On a real multi-asset synthetic backtest (`NVDA`, `MSFT`, `SGOV` cash sweep),
         per-day symbol P&L sums identically to exact equity delta (`< 1e-8`) and Euler
         component volatilities sum to annualized portfolio volatility within `< 1e-6`.
      2. On a flat zero-variance portfolio (and `< 2` days), returns `0.0` vol & `0.0` error.
    """
    # 1. Flat zero-variance & short-series edge cases
    flat_res = compute_euler_holding_volatility(
        initial_equity_usd=10_000.0,
        daily_equity_exact=[10_000.0, 10_000.0, 10_000.0, 10_000.0],
        daily_symbol_pnl=[{}, {}, {}, {}],
    )
    assert flat_res["portfolio_vol_ann_pct"] == 0.0
    assert flat_res["holding_vol_contributions_pct"] == {}
    assert flat_res["reconciliation_error_pct"] == 0.0

    short_res = compute_euler_holding_volatility(10_000.0, [10_050.0], [{"NVDA": 50.0}])
    assert short_res["portfolio_vol_ann_pct"] == 0.0
    assert short_res["reconciliation_error_pct"] == 0.0

    # 2. Real synthetic multi-asset backtest with SGOV sweep + NVDA + MSFT
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = True
    settings.strategy_cfg.cash_sweep.symbol = "SGOV"

    days, batch = _build_multi_asset_swing_bars()
    cache = HistoricalBarCache(tmp_path / "euler_bt.db")
    for blist in batch.values():
        cache.upsert_bars("1d", blist)
    adapter = AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache)
    bt = BacktestEngine(settings, adapter, fee_model=SchwabZeroFeeModel())

    res = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=days[-1].isoformat(),
        clock_mode="1d",
        preloaded_batch_1d=batch,
    )
    assert len(res.daily_equity_exact) == len(res.equity_curve) == len(res.daily_symbol_pnl)
    assert len(res.daily_holding_marks) == len(res.equity_curve)
    assert res.equity_curve[-1]["equity_usd"] == res.final_equity_usd

    # Exact daily P&L conservation: sum_i pnl_{i,t} == eq_t - eq_{t-1}
    prev_eq = res.initial_equity_usd
    for eq_t, pnl_map in zip(res.daily_equity_exact, res.daily_symbol_pnl):
        assert abs(sum(pnl_map.values()) - (eq_t - prev_eq)) < 1e-8
        prev_eq = eq_t

    xray = build_risk_xray(res)
    vol = xray["volatility"]
    assert vol["portfolio_vol_ann_pct"] > 0.0
    assert len(vol["holding_vol_contributions_pct"]) >= 2
    assert vol["reconciliation_error_pct"] < 1e-6
    assert abs(sum(vol["holding_vol_contributions_pct"].values()) - vol["portfolio_vol_ann_pct"]) < 1e-6


def test_benchmark_open_anchor_qqq_spy(tmp_path: Path) -> None:
    """
    Verifies `QQQ` and `SPY` benchmark returns are anchored strictly to the first evaluated
    session OPEN (`(last_close / first_open) - 1`), and diverge from prior-close anchoring
    when Day 0 gaps at the open.
    """
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = False
    gap_idx = 80
    days, batch = _build_multi_asset_swing_bars(day0_gap_idx=gap_idx)

    cache = HistoricalBarCache(tmp_path / "bench_bt.db")
    adapter = AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache)
    bt = BacktestEngine(settings, adapter, fee_model=SchwabZeroFeeModel())
    res = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[gap_idx].isoformat(),
        end_date=days[115].isoformat(),
        clock_mode="1d",
        preloaded_batch_1d=batch,
    )

    bench_ret = compute_open_anchored_benchmark_returns(res.benchmark_bars_summary)
    for sym in ("QQQ", "SPY"):
        first_bar = batch[sym][gap_idx]
        prior_bar = batch[sym][gap_idx - 1]
        last_bar = batch[sym][115]

        info = res.benchmark_bars_summary[sym]
        assert info["first_date"] == days[gap_idx].isoformat()
        assert info["first_open"] == first_bar.open
        assert info["last_date"] == days[115].isoformat()
        assert info["last_close"] == last_bar.close

        expected_open_anchored = round(((last_bar.close / first_bar.open) - 1.0) * 100.0, 2)
        prior_close_anchored = round(((last_bar.close / prior_bar.close) - 1.0) * 100.0, 2)
        assert bench_ret[sym] == expected_open_anchored
        assert abs(bench_ret[sym] - prior_close_anchored) > 1.5


def test_stress_replay_2x_identical_trades_and_doubled_friction(tmp_path: Path) -> None:
    """
    Verifies isolated `2x` friction stress replay:
      - `1x` and `2x` produce 100% identical trade entries, share quantities, exits, exit reasons,
        and timestamps (ex-ante `edge_to_fee_multiple` & `1x` sizing held strictly constant).
      - `total_fees_usd` doubles cleanly under `2.0x` and `final_equity_1x - final_equity_2x`
        equals the `1x` total friction.
      - `equity_curve[-1]["equity_usd"] == final_equity_usd` and Euler vol reconciles `< 1e-6`
        under BOTH `1x` and `2x`.
      - `AppSettings` is completely unmutated.
    """
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = True
    settings.strategy_cfg.cash_sweep.symbol = "SGOV"
    orig_acct_mode = settings.runtime_cfg.account_mode
    orig_broker = settings.runtime_cfg.broker_provider

    days, batch = _build_multi_asset_swing_bars()
    cache = HistoricalBarCache(tmp_path / "stress_bt.db")
    adapter = AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache)
    bt = BacktestEngine(settings, adapter, fee_model=SchwabZeroFeeModel())

    res_1x = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=days[-1].isoformat(),
        clock_mode="1d",
        account_mode="MARGIN",
        realized_friction_multiplier=1.0,
        preloaded_batch_1d=batch,
    )
    res_2x = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=days[-1].isoformat(),
        clock_mode="1d",
        account_mode="MARGIN",
        realized_friction_multiplier=2.0,
        preloaded_batch_1d=batch,
    )

    assert len(res_1x.trades) >= 1
    assert len(res_1x.trades) == len(res_2x.trades)
    assert res_1x.realized_friction_multiplier == 1.0
    assert res_2x.realized_friction_multiplier == 2.0

    # 100% identical trade identity & timing
    id_keys = ("symbol", "setup", "shares", "entry_price", "exit_price", "exit_reason", "entry_time", "exit_time")
    for t1, t2 in zip(res_1x.trades, res_2x.trades):
        assert {k: t1[k] for k in id_keys} == {k: t2[k] for k in id_keys}
        assert t2["fee_usd"] >= t1["fee_usd"]
        assert t2["net_pnl_usd"] <= t1["net_pnl_usd"]

    # Doubled friction & exact equity gap
    assert res_1x.total_fees_usd > 0.0
    assert abs(res_2x.total_fees_usd - 2.0 * res_1x.total_fees_usd) <= 0.02
    assert abs((res_1x.final_equity_usd - res_2x.final_equity_usd) - res_1x.total_fees_usd) <= 0.02

    # Post-Step-4 EOD snapshot alignment & Euler reconciliation under both 1x and 2x
    for r in (res_1x, res_2x):
        assert r.equity_curve[-1]["equity_usd"] == r.final_equity_usd
        assert abs(r.daily_equity_exact[-1] - r.final_equity_usd) <= 0.01
        xray = build_risk_xray(r)
        assert xray["volatility"]["reconciliation_error_pct"] < 1e-6

    # Settings strictly unmutated
    assert settings.runtime_cfg.account_mode == orig_acct_mode
    assert settings.runtime_cfg.broker_provider == orig_broker


def test_walk_forward_margin_vs_cash_and_pure_1d_poison_bar(tmp_path: Path) -> None:
    """
    Verifies:
      1. `run_walk_forward_suite` executes both `MARGIN` and `CASH` (`1x` + `2x` stress)
         using `preloaded_batch_1d` without mutating `settings.runtime_cfg.account_mode`.
      2. `_regime_passes_g8` implements exact normal & degenerate (<5 trades / PF>=9.9) R7/R8 bars.
      3. Pure-`1d` walk-forward causality (poison-bar test): mutating ANY bar strictly after
         `decision_day` to `$0.01` leaves all decisions, trades, and equity on `<= decision_day`
         100% invariant, and mutating the final session's close leaves all executed entries 100% invariant.
      4. CLI `walk-forward` parser accepts all U6 flags cleanly.
    """
    settings = AppSettings.load()
    settings.runtime_cfg.account_mode = "MARGIN"
    settings.strategy_cfg.cash_sweep.enabled = True
    settings.strategy_cfg.cash_sweep.symbol = "SGOV"

    days, batch = _build_multi_asset_swing_bars()
    cache = HistoricalBarCache(tmp_path / "wf_bt.db")
    adapter = AlpacaMarketDataAdapter(alpaca_cfg=AlpacaDataConfig(api_key="", secret_key=""), bar_cache=cache)

    w_start = days[78].isoformat()
    w_mid = days[105].isoformat()
    w_end = days[-1].isoformat()
    suite = run_walk_forward_suite(
        settings=settings,
        data_adapter=adapter,
        tiers=("tier_25k",),
        modes=("MARGIN", "CASH"),
        include_stress_2x=True,
        preloaded_batch_1d=batch,
        symbols=["NVDA", "MSFT"],
        full_window=("full_synth", w_start, w_end),
        regime_windows=[
            ("reg_a", w_start, w_mid),
            ("reg_b", days[106].isoformat(), w_end),
        ],
        walk_forward_folds=[
            ("train_synth", w_start, w_mid),
            ("holdout_synth", days[106].isoformat(), w_end),
        ],
    )
    assert settings.runtime_cfg.account_mode == "MARGIN"
    assert "tier_25k__MARGIN" in suite["runs"]
    assert "tier_25k__CASH" in suite["runs"]
    for mode_u in ("MARGIN", "CASH"):
        rd = suite["runs"][f"tier_25k__{mode_u}"]
        assert rd["account_mode"] == mode_u
        assert set(rd["full_cycle"].keys()) == {"1x", "2x"}
        assert rd["full_cycle"]["1x"]["account_mode"] == mode_u
        assert rd["full_cycle"]["2x"]["realized_friction_multiplier"] == 2.0
        assert "risk_xray" in rd["full_cycle"]["1x"]
        assert rd["full_cycle"]["1x"]["risk_xray"]["volatility"]["reconciliation_error_pct"] < 1e-6

    # Exact R7/R8 `_regime_passes_g8` unit checks
    base_norm = {"total_closed_trades": 20, "profit_factor": 1.20, "max_drawdown_pct": 12.0, "net_return_pct": 8.0}
    assert _regime_passes_g8({**base_norm, "profit_factor": 1.25}, base_norm) is True
    assert _regime_passes_g8({**base_norm, "profit_factor": 1.24}, base_norm) is False
    assert _regime_passes_g8({**base_norm, "max_drawdown_pct": 10.0, "profit_factor": 1.20}, base_norm) is True
    assert _regime_passes_g8({**base_norm, "max_drawdown_pct": 10.0, "profit_factor": 1.19}, base_norm) is False

    base_deg = {"total_closed_trades": 3, "profit_factor": 9.99, "max_drawdown_pct": 6.0, "net_return_pct": 4.0}
    assert _regime_passes_g8({**base_deg, "net_return_pct": 5.0, "max_drawdown_pct": 6.5}, base_deg) is True
    assert _regime_passes_g8({**base_deg, "net_return_pct": 5.0, "max_drawdown_pct": 6.6}, base_deg) is False
    assert _regime_passes_g8({**base_deg, "max_drawdown_pct": 4.0, "net_return_pct": 4.0}, base_deg) is True
    assert _regime_passes_g8({**base_deg, "max_drawdown_pct": 4.0, "net_return_pct": 3.9}, base_deg) is False

    # Pure-1d Poison-Bar Causality Test:
    # (a) Poisoning every bar strictly after `decision_day` leaves the run through `decision_day` 100% invariant
    decision_idx = 104
    decision_day = days[decision_idx]
    poisoned_future = {
        sym: [
            Bar(b.symbol, b.timestamp, 0.01, 0.01, 0.01, 0.01, 1.0) if idx_b > decision_idx else b
            for idx_b, b in enumerate(blist)
        ]
        for sym, blist in batch.items()
    }
    bt = BacktestEngine(settings, adapter, fee_model=SchwabZeroFeeModel())
    r_clean = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=decision_day.isoformat(),
        clock_mode="1d",
        preloaded_batch_1d=batch,
    )
    r_future_poison = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=decision_day.isoformat(),
        clock_mode="1d",
        preloaded_batch_1d=poisoned_future,
    )
    assert r_future_poison.final_equity_usd == r_clean.final_equity_usd
    assert r_future_poison.trades == r_clean.trades
    assert r_future_poison.equity_curve == r_clean.equity_curve
    assert r_future_poison.daily_symbol_pnl == r_clean.daily_symbol_pnl

    # (b) Poisoning the final session's close (keeping open/high/low intact) cannot retroactively alter executed entries
    final_idx = 90
    poisoned_last_close = {
        sym: [
            Bar(b.symbol, b.timestamp, b.open, b.high, b.low, 0.01, b.volume) if idx_b == final_idx else b
            for idx_b, b in enumerate(blist)
        ]
        for sym, blist in batch.items()
    }
    r_end_clean = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=days[final_idx].isoformat(),
        clock_mode="1d",
        preloaded_batch_1d=batch,
    )
    r_end_poison = bt.run_swing(
        tier_key="tier_25k",
        symbols=["NVDA", "MSFT"],
        start_date=days[78].isoformat(),
        end_date=days[final_idx].isoformat(),
        clock_mode="1d",
        preloaded_batch_1d=poisoned_last_close,
    )
    # Executed entry prices & timestamps through `final_idx` (all filled at <= final_idx Open) are 100% invariant
    assert [t["entry_time"] for t in r_end_poison.trades] == [t["entry_time"] for t in r_end_clean.trades]
    assert r_end_poison.equity_curve[:-1] == r_end_clean.equity_curve[:-1]

    # End-to-end smoke check of G8 setup ablation & challenger gate on preloaded synthetic 1d batch
    ablation = run_g8_setup_ablation(
        settings=settings,
        data_adapter=adapter,
        tier_key="tier_25k",
        account_mode="MARGIN",
        preloaded_batch_1d=batch,
        symbols=["NVDA", "MSFT"],
    )
    assert set(ablation["single_setups"].keys()) == {SetupType.DONCHIAN_20D_RS.value}
    assert ablation["minimal_pairs"] == {}
    assert ablation["anchor_setup"] == SetupType.DONCHIAN_20D_RS.value
    assert ablation["retained_setups"] == [SetupType.DONCHIAN_20D_RS.value]
    assert set(ablation["retained_setups"]) | set(ablation["pruned_setups"]) == set(ablation["single_setups"].keys())

    challenger = run_g8_challenger_gate(
        settings=settings,
        data_adapter=adapter,
        allowed_setups=ablation["retained_setups"],
        tier_key="tier_25k",
        account_mode="MARGIN",
        preloaded_batch_1d=batch,
        cross_check_tiers=("tier_10k",),
        symbols=["NVDA", "MSFT"],
    )
    assert set(challenger["variants"].keys()) == {"fixed_baseline", "adaptive_vol", "adaptive_chandelier", "both"}
    for ch_key in ("adaptive_vol", "adaptive_chandelier", "both"):
        assert challenger["verdicts"][ch_key]["verdict"] in ("ADOPT", "REJECT")
    assert "tier_10k__MARGIN" in challenger["cross_checks"]
    assert "tier_25k__CASH" in challenger["cross_checks"]

    # CLI walk-forward argument parsing smoke check
    parsed = build_parser().parse_args(
        [
            "walk-forward",
            "--tiers",
            "tier_3k,tier_25k",
            "--modes",
            "MARGIN,CASH",
            "--ablate",
            "--challengers",
            "--stress-2x",
            "--json",
        ]
    )
    assert parsed.cmd == "walk-forward"
    assert parsed.tiers == "tier_3k,tier_25k"
    assert parsed.modes == "MARGIN,CASH"
    assert parsed.ablate is True
    assert parsed.challengers is True
    assert parsed.stress_2x is True
    assert parsed.json is True


def test_g8_threshold_exact_float_boundary_precision() -> None:
    """
    Regression for IEEE-754 boundary precision in G8 gates:
    `1.15 - 1.10 == 0.04999999999999982`, `2.3 - 1.3 == 0.9999999999999998`,
    and `1.28 - 1.30 == -0.020000000000000018` must satisfy exact `>= 0.05`,
    `>= 1.0`, and `>= -0.02` thresholds.
    """
    from zy_quant.backtest.walk_forward import _full_cycle_non_degraded, _regime_passes_g8

    assert _regime_passes_g8(
        {"total_closed_trades": 20, "profit_factor": 1.15, "max_drawdown_pct": 10.0, "net_return_pct": 10.0},
        {"total_closed_trades": 20, "profit_factor": 1.10, "max_drawdown_pct": 10.0, "net_return_pct": 9.0},
    )
    assert _regime_passes_g8(
        {"total_closed_trades": 20, "profit_factor": 1.65, "max_drawdown_pct": 10.0, "net_return_pct": 10.0},
        {"total_closed_trades": 20, "profit_factor": 1.60, "max_drawdown_pct": 10.0, "net_return_pct": 9.0},
    )
    assert _regime_passes_g8(
        {"total_closed_trades": 2, "profit_factor": 9.99, "max_drawdown_pct": 5.5, "net_return_pct": 2.3},
        {"total_closed_trades": 2, "profit_factor": 9.99, "max_drawdown_pct": 5.0, "net_return_pct": 1.3},
    )
    assert _full_cycle_non_degraded(
        {"profit_factor": 1.28, "max_drawdown_pct": 10.0},
        {"profit_factor": 1.30, "max_drawdown_pct": 12.0},
    )





