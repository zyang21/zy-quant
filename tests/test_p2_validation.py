from __future__ import annotations

from collections import Counter
from datetime import date
import sqlite3
from pathlib import Path
from typing import Any, List

from zy_quant.backtest.engine import BacktestEngine
from zy_quant.config import AlpacaDataConfig, AppSettings, UniverseSecurity
from zy_quant.gateway.alpaca_adapter import AlpacaMarketDataAdapter
from zy_quant.gateway.yfinance_adapter import YahooMarketDataAdapter
from zy_quant.intel.universe_manager import (
    LIQUID_US_EQUITY_CANDIDATES,
    PointInTimeUniverseFilter,
    rebalance_universe_with_buffer,
)
from zy_quant.risk.mandate_gate import resolve_single_asset_cap_pct
from zy_quant.storage.bar_cache import HistoricalBarCache
from zy_quant.storage.state_store import StateStore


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

