from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time as dt_time, timedelta, timezone
import json
import sqlite3
from pathlib import Path
from typing import Any, List

from zy_quant.backtest.engine import BacktestEngine
from zy_quant.config import AlpacaDataConfig, AppSettings, UniverseSecurity
from zy_quant.gateway.alpaca_adapter import AlpacaMarketDataAdapter, build_causal_partial_1d_bar
from zy_quant.gateway.yfinance_adapter import YahooMarketDataAdapter
from zy_quant.intel.earnings_calendar import (
    HistoricalEarningsStore,
    classify_earnings_timestamp_et,
)
from zy_quant.intel.market_hours import ET_TZ, add_trading_days
from zy_quant.intel.universe_manager import (
    LIQUID_US_EQUITY_CANDIDATES,
    PointInTimeUniverseFilter,
    rebalance_universe_with_buffer,
)
from zy_quant.models import Bar, EarningsEvent, RegimeLight, SetupType
from zy_quant.risk.mandate_gate import resolve_single_asset_cap_pct
from zy_quant.storage.bar_cache import HistoricalBarCache
from zy_quant.storage.state_store import StateStore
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
    Verifies a single multi-quarter swing backtest handles concurrent Q1 `PEAD_CONTINUATION` +
    Q2 `+14d` blackout veto + Q2 `PRE_EARNINGS_CUSHION` exit without Q3 leakage, AND verifies
    `BacktestEngine` loads `SGOV` bars automatically into `batch_1d` when `cash_sweep.enabled`
    is true even when `symbols=None`.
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

    # Direct verification: Q1 PEAD signal fires on idx 78 while Q2 upcoming is concurrently present
    swing_eng = DailySwingSignalEngine(
        settings.strategy_cfg.entry, settings.strategy_cfg.regime, settings.strategy_cfg.swing
    )
    up_pead, past_pead = store.resolve_for_date("NVDA", days[q1_pead_idx])
    assert up_pead == EarningsEvent("NVDA", days[q2_report_idx], "BMO")
    assert past_pead == EarningsEvent("NVDA", days[q1_report_idx], "AMC")
    pead_sig = swing_eng.evaluate_entry(
        symbol="NVDA",
        sector="Semiconductors",
        regime_light=RegimeLight.GREEN,
        watchlist_score=85.0,
        stock_daily_bars=nvda_bars,
        qqq_daily_bars=qqq_bars,
        as_of_date=days[q1_pead_idx],
        upcoming_earnings=up_pead,
        past_earnings=past_pead,
        include_completed_as_of=True,
    )
    assert pead_sig is not None
    assert pead_sig.setup == SetupType.PEAD_CONTINUATION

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
    pead_trades = [t for t in res.trades if t["symbol"] == "NVDA" and t["setup"] == SetupType.PEAD_CONTINUATION.value]
    assert len(pead_trades) >= 1
    assert any(t["exit_reason"] == "PRE_EARNINGS_CUSHION" for t in pead_trades)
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
            nb = _make_daily_bar("NVDA", d_val, pre_c * 1.045, c_px + 0.6, pre_c * 1.04, c_px, 30_000_000)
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
    up_ev, past_ev = store.resolve_for_date("NVDA", session_day)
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
    assert sig_clean.setup == SetupType.PEAD_CONTINUATION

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


