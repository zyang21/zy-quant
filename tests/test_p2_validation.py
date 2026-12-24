from __future__ import annotations

import sqlite3
from pathlib import Path

from zy_quant.config import AppSettings
from zy_quant.risk.mandate_gate import resolve_single_asset_cap_pct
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
