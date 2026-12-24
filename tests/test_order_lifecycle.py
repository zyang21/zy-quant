from __future__ import annotations

import math
import sqlite3
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from zy_quant.config import AppSettings
from zy_quant.gateway.alpaca_paper_adapter import (
    map_alpaca_order_status,
    parse_alpaca_order_dict,
)
from zy_quant.gateway.base import BrokerExecutionAdapter, MarketDataAdapter
from zy_quant.gateway.schwab_adapter import (
    map_schwab_order_status,
    parse_schwab_order_dict,
)
from zy_quant.intel.market_hours import ET_TZ, add_trading_days
from zy_quant.models import (
    Bar,
    BrokerOrderUpdate,
    CapitalFlowSnapshot,
    OrderSide,
    OrderStatus,
    PositionPlan,
    QuoteSnapshot,
    SetupType,
)
from zy_quant.risk.mandate_gate import MandateRiskGate
from zy_quant.runtime.alerts import AlertNotifier
from zy_quant.runtime.daemon import TradingDaemon
from zy_quant.storage.state_store import StateStore


class FakeAsyncBrokerGateway(MarketDataAdapter, BrokerExecutionAdapter):
    """Deterministic test double for broker async order push & polling."""

    def __init__(self, has_account: bool = True, trd_env: str = "SIMULATE") -> None:
        self._has_account = has_account
        self.trd_env_name = trd_env
        self.last_order_sync_ok = True
        self.last_position_sync_ok = True
        self.last_stop_sync_ok = True
        self._callbacks: List[Callable[[BrokerOrderUpdate], Any]] = []
        self.open_orders: Dict[str, BrokerOrderUpdate] = {}
        self.cancelled_order_ids: List[str] = []
        self.protective_stops: Dict[str, tuple[float, float, str]] = {}
        self.exact_fees: Dict[str, float] = {}
        self._next_oid = 1000
        self.bars_15m: Dict[str, List[Bar]] = {}
        self.bars_1d: Dict[str, List[Bar]] = {}
        self.push_synchronously_before_return = False

    def is_connected(self) -> bool:
        return True

    def connect(self) -> bool:
        return True

    def has_target_account(self) -> bool:
        return self._has_account

    def register_order_callback(self, callback: Callable[[BrokerOrderUpdate], Any]) -> None:
        self._callbacks.append(callback)

    def emit_push(self, update: BrokerOrderUpdate) -> None:
        self.open_orders[update.broker_order_id] = update
        for cb in list(self._callbacks):
            cb(update)

    def sync_open_orders(self, refresh_cache: bool = False) -> List[BrokerOrderUpdate]:
        return list(self.open_orders.values())

    def query_order_fee(self, order_id: str) -> Optional[float]:
        return self.exact_fees.get(order_id)

    def get_account_summary(self) -> Dict[str, float]:
        return {
            "equity_usd": 10000.0,
            "cash_usd": 10000.0,
            "market_val_usd": 0.0,
            "buying_power_usd": 10000.0,
            "connected": 1.0,
        }

    def get_open_positions(self) -> Dict[str, Dict[str, float]]:
        return {}

    def place_limit_order(
        self, symbol: str, side: OrderSide, shares: float, limit_price: float, remark: str = ""
    ) -> Optional[str]:
        self._next_oid += 1
        oid = f"BRK-{self._next_oid}"
        upd = BrokerOrderUpdate(
            broker_order_id=oid,
            symbol=symbol,
            side=side,
            order_type="LIMIT",
            status=OrderStatus.SUBMITTED,
            raw_status="SUBMITTED",
            qty=shares,
            price=limit_price,
            filled_shares=0.0,
            avg_fill_price=None,
            remark=remark,
        )
        self.open_orders[oid] = upd
        if self.push_synchronously_before_return:
            # Simulate fast callback delivering FILLED before place_limit_order returns on main thread!
            fast_fill = BrokerOrderUpdate(
                broker_order_id=oid,
                symbol=symbol,
                side=side,
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                raw_status="FILLED_ALL",
                qty=shares,
                price=limit_price,
                filled_shares=shares,
                avg_fill_price=round(limit_price - 0.05, 2),
                remark=remark,
            )
            self.emit_push(fast_fill)
        return oid

    def place_or_update_protective_stop(
        self,
        symbol: str,
        shares: float,
        stop_price: float,
        existing_order_id: Optional[str] = None,
    ) -> Optional[str]:
        oid = existing_order_id or f"STOP-{symbol}-9001"
        self.protective_stops[symbol] = (shares, stop_price, oid)
        self.last_stop_sync_ok = True
        return oid

    def cancel_order(self, order_id: str) -> bool:
        self.cancelled_order_ids.append(order_id)
        existing = self.open_orders.get(order_id)
        if existing and existing.status.is_active:
            raw = "CANCELLED_PART" if existing.filled_shares > 0 else "CANCELLED_ALL"
            self.open_orders[order_id] = BrokerOrderUpdate(
                broker_order_id=existing.broker_order_id,
                symbol=existing.symbol,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderStatus.CANCELLED,
                raw_status=raw,
                qty=existing.qty,
                price=existing.price,
                filled_shares=existing.filled_shares,
                avg_fill_price=existing.avg_fill_price,
                remark=existing.remark,
            )
        return True

    def get_bars(self, symbol: str, timeframe: str = "15m", days: int = 30) -> List[Bar]:
        if timeframe == "15m":
            return self.bars_15m.get(symbol, [])
        return self.bars_1d.get(symbol, [])

    def get_quote(self, symbol: str) -> Optional[QuoteSnapshot]:
        b15 = self.bars_15m.get(symbol)
        b1d = self.bars_1d.get(symbol)
        px = b15[-1].close if b15 else (b1d[-1].close if b1d else 141.0)
        return QuoteSnapshot(
            symbol=symbol,
            last_price=px,
            bid=round(px - 0.02, 2),
            ask=round(px + 0.02, 2),
            avg_daily_dollar_vol=2_000_000_000.0,
            timestamp=datetime(2026, 11, 25, 20, 45, tzinfo=timezone.utc),
        )

    def get_capital_flow(self, symbol: str) -> Optional[CapitalFlowSnapshot]:
        return CapitalFlowSnapshot(
            symbol=symbol,
            super_large_inflow=5_000_000.0,
            super_large_outflow=1_000_000.0,
            large_inflow=3_000_000.0,
            large_outflow=1_000_000.0,
        )

    def get_vix_level(self) -> float:
        return 16.5


def _make_swing_test_settings() -> AppSettings:
    settings = AppSettings.load()
    settings.strategy_cfg.cash_sweep.enabled = False
    settings.watchlist_cfg.universe = [
        u for u in settings.watchlist_cfg.universe if u.symbol in ("QQQ", "SPY", "NVDA", "MSFT")
    ]
    return settings


def _build_swing_vcp_bars(
    symbol: str,
    session_utc: datetime,
    wave_freq: float,
    wave_phase: float,
    is_benchmark: bool = False,
) -> tuple[List[Bar], List[Bar]]:
    """
    Constructs 270 completed Stage-2 daily bars (strictly `< session_date`) + today's RTH 15m
    session bars that aggregate into a causal `VCP_PIVOT_BREAKOUT` partial daily bar at 15:45 ET.
    """
    sess_d = session_utc.astimezone(ET_TZ).date()
    n_hist = 270
    hist_dates = [add_trading_days(sess_d, -(n_hist - i)) for i in range(n_hist)]

    daily: List[Bar] = []
    for i, d_cur in enumerate(hist_dates):
        ts = datetime(d_cur.year, d_cur.month, d_cur.day, 5, 0, tzinfo=timezone.utc)
        if is_benchmark:
            px = round(420.0 + i * 0.25 + math.sin(i * 0.23) * 1.2, 2)
            daily.append(Bar(symbol, ts, px - 1.0, px + 1.5, px - 1.5, px, 40_000_000.0))
            continue

        # Distinct wave phases guarantee low 60d pairwise correlation between NVDA and MSFT (< 0.75)
        w = math.sin(i * wave_freq + wave_phase)
        if i < n_hist - 20:
            px = round(92.0 + i * 0.18 + w * 2.2, 2)
            hi, lo, op, vol = round(px + 2.0, 2), round(px - 2.0, 2), round(px - 0.3, 2), 20_000_000.0
        elif i < n_hist - 5:
            # First 15 days of 20d base: wider daily swings (`atr_20 ~ 3.4`), pivot high <= 139.8
            px = round(135.5 + (i - (n_hist - 20)) * 0.16 + w * 1.1, 2)
            hi = min(139.8, round(px + 1.9, 2))
            lo = round(px - 1.9, 2)
            op = round(px - 0.2, 2)
            vol = 20_000_000.0
        else:
            # Final 5 days before breakout: tight VCP contraction (`atr_5 ~ 1.0 <= 0.90 * atr_20`)
            px = round(138.6 + ((i % 2) * 0.25), 2)
            hi, lo, op, vol = round(px + 0.5, 2), round(px - 0.5, 2), round(px - 0.1, 2), 16_000_000.0
        daily.append(Bar(symbol, ts, op, hi, lo, px, vol))

    # Build completed RTH 15m session bars for `sess_d` (09:30..15:30 ET -> 25 bars, all completed by 15:45 ET)
    bars_15m: List[Bar] = []
    n_bars = 25
    if is_benchmark:
        base_c = daily[-1].close + 0.8
        for k in range(n_bars):
            ts_et = datetime.combine(sess_d, time(9, 30), tzinfo=ET_TZ) + timedelta(minutes=15 * k)
            bars_15m.append(
                Bar(symbol, ts_et.astimezone(timezone.utc), base_c - 0.4, base_c + 0.6, base_c - 0.6, base_c, 1_600_000.0)
            )
    else:
        # Breakout above prior 20d pivot high (<= 139.8) -> close 141.0, strong range close, RVOL ~ 1.85x
        per_vol = 37_000_000.0 / float(n_bars)
        for k in range(n_bars):
            ts_et = datetime.combine(sess_d, time(9, 30), tzinfo=ET_TZ) + timedelta(minutes=15 * k)
            frac = (k + 1) / float(n_bars)
            bo = round(139.2 + (141.0 - 139.2) * (k / float(n_bars)), 2)
            bc = round(139.2 + (141.0 - 139.2) * frac, 2)
            bh = 141.2 if k == n_bars - 1 else max(bo, bc)
            bl = 139.1 if k == 0 else min(bo, bc)
            bars_15m.append(Bar(symbol, ts_et.astimezone(timezone.utc), bo, bh, bl, bc, per_vol))

    return bars_15m, daily


def _seed_bullish_swing_market(gw: FakeAsyncBrokerGateway, now_utc: datetime) -> None:
    qqq_15m, qqq_1d = _build_swing_vcp_bars("QQQ", now_utc, 0.23, 0.0, is_benchmark=True)
    spy_15m, spy_1d = _build_swing_vcp_bars("SPY", now_utc, 0.23, 0.4, is_benchmark=True)
    nvda_15m, nvda_1d = _build_swing_vcp_bars("NVDA", now_utc, 0.47, 0.0, is_benchmark=False)
    msft_15m, msft_1d = _build_swing_vcp_bars("MSFT", now_utc, 1.13, 1.7, is_benchmark=False)

    gw.bars_15m["QQQ"] = qqq_15m
    gw.bars_1d["QQQ"] = qqq_1d
    gw.bars_15m["SPY"] = spy_15m
    gw.bars_1d["SPY"] = spy_1d
    gw.bars_15m["NVDA"] = nvda_15m
    gw.bars_1d["NVDA"] = nvda_1d
    gw.bars_15m["MSFT"] = msft_15m
    gw.bars_1d["MSFT"] = msft_1d


def _new_test_daemon(
    settings: AppSettings, store: StateStore, gw: FakeAsyncBrokerGateway
) -> TradingDaemon:
    daemon = TradingDaemon(settings, store=store, gateway=gw, notifier=AlertNotifier())
    daemon.earnings_feed.get_upcoming_events = lambda **kw: {}  # type: ignore[method-assign]
    return daemon


def test_sqlite_legacy_orders_schema_migrates_idempotently(tmp_path: Path) -> None:
    db_file = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_file))
    conn.execute(
        """
        CREATE TABLE orders (
            client_order_id TEXT PRIMARY KEY,
            broker_order_id TEXT,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            shares REAL NOT NULL,
            limit_price REAL NOT NULL,
            fill_price REAL,
            fee_usd REAL DEFAULT 0.0,
            status TEXT NOT NULL,
            reason TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        INSERT INTO orders(client_order_id, broker_order_id, symbol, side, shares, limit_price, status, created_at, updated_at)
        VALUES ('OLD-1', 'B-1', 'AAPL', 'BUY', 5.0, 200.0, 'FILLED', '2026-11-01T15:00:00+00:00', '2026-11-01T15:00:00+00:00')
        """
    )
    conn.commit()
    conn.close()

    store = StateStore(db_file)
    migrated = store.get_order("OLD-1")
    assert migrated is not None
    assert migrated["symbol"] == "AAPL"
    assert float(migrated["filled_shares"]) == 0.0
    assert migrated["plan_json"] == "{}"


def test_async_buy_submitted_partial_filled_and_idempotent_poll(tmp_path: Path) -> None:
    settings = _make_swing_test_settings()
    store = StateStore(tmp_path / "sim_async.db")
    gw = FakeAsyncBrokerGateway(has_account=True, trd_env="SIMULATE")
    now_utc = datetime(2026, 11, 25, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    _seed_bullish_swing_market(gw, now_utc)

    daemon = _new_test_daemon(settings, store, gw)

    # 1. Run EOD swing pipeline on tier_10k: orders are SUBMITTED, NOT immediately FILLED!
    res = daemon.step_scheduled(tier_override="tier_10k", now_override=now_utc)
    assert len(res["entries"]) == 2
    assert res["next_sleep_minutes"] == 1  # Fast 1m wake-up while orders are in-flight

    # No OpenPosition or protective stop may exist while dealt_qty == 0!
    assert store.get_positions() == {}
    assert gw.protective_stops == {}

    active_orders = store.get_active_orders(side=OrderSide.BUY)
    assert len(active_orders) == 2
    nvda_ord = next(o for o in active_orders if o["symbol"] == "NVDA")
    assert nvda_ord["status"] == OrderStatus.SUBMITTED.value
    planned_qty = float(nvda_ord["shares"])
    assert planned_qty >= 2.0
    oid = nvda_ord["broker_order_id"]

    # 2. Broker push callback delivers PARTIAL_FILLED (4 shares @ $140.85)
    part_qty = 4.0 if planned_qty > 4.0 else 1.0
    gw.emit_push(
        BrokerOrderUpdate(
            broker_order_id=oid,
            symbol="NVDA",
            side=OrderSide.BUY,
            order_type="LIMIT",
            status=OrderStatus.PARTIAL_FILLED,
            raw_status="FILLED_PART",
            qty=planned_qty,
            price=float(nvda_ord["limit_price"]),
            filled_shares=part_qty,
            avg_fill_price=140.85,
            remark=nvda_ord["client_order_id"],
        )
    )

    pos_map = store.get_positions()
    assert "NVDA" in pos_map
    assert pos_map["NVDA"].shares == part_qty
    assert pos_map["NVDA"].entry_price == 140.85
    assert pos_map["NVDA"].setup == SetupType.VCP_PIVOT_BREAKOUT.value
    assert gw.protective_stops["NVDA"][0] == part_qty

    # 3. Broker push callback delivers FILLED_ALL for total planned_qty @ $140.92
    gw.emit_push(
        BrokerOrderUpdate(
            broker_order_id=oid,
            symbol="NVDA",
            side=OrderSide.BUY,
            order_type="LIMIT",
            status=OrderStatus.FILLED,
            raw_status="FILLED_ALL",
            qty=planned_qty,
            price=float(nvda_ord["limit_price"]),
            filled_shares=planned_qty,
            avg_fill_price=140.92,
            remark=nvda_ord["client_order_id"],
        )
    )

    pos_after = store.get_positions()["NVDA"]
    assert pos_after.shares == planned_qty  # Exact delta reconciled, zero double counting!
    assert pos_after.entry_price == 140.92
    assert gw.protective_stops["NVDA"][0] == planned_qty

    # 4. Subsequent polling via reconcile_open_orders() is 100% idempotent
    daemon.reconcile_open_orders(now=now_utc + timedelta(seconds=20))
    assert store.get_positions()["NVDA"].shares == planned_qty
    final_ord = store.get_order(nvda_ord["client_order_id"])
    assert final_ord is not None
    assert final_ord["status"] == OrderStatus.FILLED.value
    assert float(final_ord["fee_usd"]) == 0.0  # Exact $0.00 Schwab BUY hard fee!


def test_in_flight_slot_lock_and_unfilled_ttl_expiry_releases_budget(tmp_path: Path) -> None:
    settings = _make_swing_test_settings()
    store = StateStore(tmp_path / "ttl_slot.db")
    gw = FakeAsyncBrokerGateway(has_account=True, trd_env="SIMULATE")
    now_utc = datetime(2026, 11, 25, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    _seed_bullish_swing_market(gw, now_utc)

    daemon = _new_test_daemon(settings, store, gw)

    # tier_1k allows only max_concurrent_positions=1, max_trades_per_day=2
    res1 = daemon.step_scheduled(tier_override="tier_1k", now_override=now_utc)
    assert len(res1["entries"]) == 1  # First leader takes the single in-flight slot; second is blocked!
    active_buys = store.get_active_orders(side=OrderSide.BUY)
    assert len(active_buys) == 1
    taken_sym = active_buys[0]["symbol"]
    other_sym = "MSFT" if taken_sym == "NVDA" else "NVDA"

    # Verify MandateRiskGate explicitly blocks the other symbol while first order is SUBMITTED
    tier_1k = settings.tiers_cfg.get_active("tier_1k")
    gate = MandateRiskGate(store, settings.strategy_cfg.daemon)
    other_plan = PositionPlan(
        symbol=other_sym,
        sector="Technology" if other_sym == "MSFT" else "Semiconductors",
        shares=2.0,
        entry_price=141.0,
        limit_price=141.08,
        initial_stop=135.5,
        risk_per_share=5.5,
        total_risk_usd=11.0,
        notional_usd=282.0,
        estimated_round_trip_fee_usd=0.05,
        expected_reward_r=2.5,
        expectancy_r=0.55,
        setup=SetupType.VCP_PIVOT_BREAKOUT,
    )
    decision = gate.check_entry(other_plan, tier_1k, 1000.0, {}, now=now_utc + timedelta(seconds=30))
    assert decision.allowed is False
    assert "in-flight" in decision.reason.lower()

    # Advance past entry_order_ttl_seconds (90s -> 100s) with 0 fills: order cancels & expires!
    events = daemon.reconcile_open_orders(now=now_utc + timedelta(seconds=100))
    assert any("EXPIRED" in e for e in events)
    assert len(gw.cancelled_order_ids) == 1
    assert store.get_active_orders() == []
    assert store.get_positions() == {}

    # Because 0 shares filled ($0 fee), the expired order does NOT burn the trade budget,
    # and the slot is unlocked for the next candidate!
    decision_after = gate.check_entry(
        other_plan, tier_1k, 1000.0, {}, now=now_utc + timedelta(seconds=105)
    )
    assert decision_after.allowed is True


def test_partial_fill_ttl_timeout_cancels_remainder_and_locks_partial_position(
    tmp_path: Path,
) -> None:
    settings = _make_swing_test_settings()
    store = StateStore(tmp_path / "partial_ttl.db")
    gw = FakeAsyncBrokerGateway(has_account=True, trd_env="SIMULATE")
    now_utc = datetime(2026, 11, 25, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    _seed_bullish_swing_market(gw, now_utc)

    daemon = _new_test_daemon(settings, store, gw)
    daemon.step_scheduled(tier_override="tier_10k", now_override=now_utc)

    nvda_ord = next(o for o in store.get_active_orders(side=OrderSide.BUY) if o["symbol"] == "NVDA")
    oid = nvda_ord["broker_order_id"]

    # Partial fill of 3 shares arrives at t+20s
    gw.emit_push(
        BrokerOrderUpdate(
            broker_order_id=oid,
            symbol="NVDA",
            side=OrderSide.BUY,
            order_type="LIMIT",
            status=OrderStatus.PARTIAL_FILLED,
            raw_status="FILLED_PART",
            qty=float(nvda_ord["shares"]),
            price=float(nvda_ord["limit_price"]),
            filled_shares=3.0,
            avg_fill_price=140.95,
            remark=nvda_ord["client_order_id"],
        )
    )

    # At t+95s, TTL cancels remaining unfilled shares and transitions order to terminal CANCELLED
    daemon.reconcile_open_orders(now=now_utc + timedelta(seconds=95))
    updated = store.get_order(nvda_ord["client_order_id"])
    assert updated is not None
    assert updated["status"] == OrderStatus.CANCELLED.value
    assert float(updated["filled_shares"]) == 3.0
    assert float(updated["fee_usd"]) == 0.0

    # OpenPosition retains exact 3.0 shares with matching 3.0-share protective stop!
    pos = store.get_positions()["NVDA"]
    assert pos.shares == 3.0
    assert gw.protective_stops["NVDA"][0] == 3.0


def test_fast_push_before_place_order_returns_and_server_side_stop_fill(tmp_path: Path) -> None:
    settings = _make_swing_test_settings()
    store = StateStore(tmp_path / "fast_push.db")
    gw = FakeAsyncBrokerGateway(has_account=True, trd_env="REAL")
    gw.push_synchronously_before_return = True
    now_utc = datetime(2026, 11, 25, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    _seed_bullish_swing_market(gw, now_utc)

    daemon = _new_test_daemon(settings, store, gw)
    daemon.step_scheduled(tier_override="tier_1k", now_override=now_utc)

    # Even though push fired inside place_limit_order() before broker_oid returned,
    # remark == client_order_id matched it AND status stayed FILLED (not overwritten to SUBMITTED)!
    pos_map = store.get_positions()
    assert len(pos_map) == 1
    sym = next(iter(pos_map.keys()))
    orders = store.query_orders(symbol=sym)
    assert len(orders) == 1
    assert orders[0]["status"] == OrderStatus.FILLED.value
    pos = pos_map[sym]
    stop_oid = pos.broker_stop_order_id
    assert stop_oid is not None

    # Now simulate broker executing the server-side STOP order on a sharp drop with exact REAL fee
    gw.exact_fees[stop_oid] = 2.37
    gw.emit_push(
        BrokerOrderUpdate(
            broker_order_id=stop_oid,
            symbol=sym,
            side=OrderSide.SELL,
            order_type="STOP",
            status=OrderStatus.FILLED,
            raw_status="FILLED_ALL",
            qty=pos.shares,
            price=pos.current_stop,
            filled_shares=pos.shares,
            avg_fill_price=pos.current_stop - 0.05,
            remark="zy-quant protective stop",
        )
    )

    assert sym not in store.get_positions()
    closed = store.query_closed_trades(symbol=sym)
    assert len(closed) == 1
    assert closed[0]["exit_reason"] == "INITIAL_ATR_STOP"
    # Round-trip fee = $0.00 Schwab BUY fee + exact REAL sell_fee ($2.37)
    assert round(float(closed[0]["fee_usd"]), 2) == 2.37


def test_schwab_and_alpaca_order_status_mappers_and_row_parsers() -> None:
    assert map_schwab_order_status("FILLED", 10) == OrderStatus.FILLED
    assert map_schwab_order_status("WORKING", 4) == OrderStatus.PARTIAL_FILLED
    assert map_schwab_order_status("CANCELED", 4) == OrderStatus.CANCELLED
    assert map_schwab_order_status("EXPIRED", 0) == OrderStatus.EXPIRED
    assert map_schwab_order_status("REJECTED", 0) == OrderStatus.FAILED

    parsed = parse_schwab_order_dict(
        {
            "orderId": "998877",
            "orderType": "LIMIT",
            "status": "WORKING",
            "quantity": 10.0,
            "price": 141.0,
            "filledQuantity": 6.0,
            "orderLegCollection": [
                {"instruction": "BUY", "quantity": 10.0, "instrument": {"symbol": "NVDA", "assetType": "EQUITY"}}
            ],
            "orderActivityCollection": [
                {"activityType": "EXECUTION", "executionLegs": [{"quantity": 6.0, "price": 140.88}]}
            ],
        },
        remark_lookup={"998877": "BUY-NVDA-202611251500"},
    )
    assert parsed is not None
    assert parsed.symbol == "NVDA"
    assert parsed.status == OrderStatus.PARTIAL_FILLED
    assert parsed.filled_shares == 6.0
    assert parsed.avg_fill_price == 140.88
    assert parsed.remark == "BUY-NVDA-202611251500"

    assert map_alpaca_order_status("filled", 5) == OrderStatus.FILLED
    assert parse_alpaca_order_dict({"id": "R1", "status": "replaced", "filled_qty": "0"}) is None


def test_paper_local_mode_preserves_immediate_virtual_execution(tmp_path: Path) -> None:
    settings = _make_swing_test_settings()
    store = StateStore(tmp_path / "paper_local.db")
    gw = FakeAsyncBrokerGateway(has_account=False, trd_env="SIMULATE")
    now_utc = datetime(2026, 11, 25, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    _seed_bullish_swing_market(gw, now_utc)

    daemon = _new_test_daemon(settings, store, gw)
    res = daemon.step_scheduled(tier_override="tier_1k", now_override=now_utc)

    assert len(res["entries"]) == 1
    pos_map = store.get_positions()
    assert len(pos_map) == 1
    sym = next(iter(pos_map.keys()))
    orders = store.query_orders(symbol=sym)
    assert orders[0]["status"] == OrderStatus.FILLED.value
    assert orders[0]["broker_order_id"] == "PAPER-LOCAL"


def test_unfilled_sell_exit_ttl_timeout_rearms_server_side_protective_stop(tmp_path: Path) -> None:
    settings = _make_swing_test_settings()
    store = StateStore(tmp_path / "sell_ttl.db")
    gw = FakeAsyncBrokerGateway(has_account=True, trd_env="REAL")
    now_utc = datetime(2026, 11, 25, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    _seed_bullish_swing_market(gw, now_utc)

    daemon = _new_test_daemon(settings, store, gw)

    # 1. Enter NVDA via EOD swing pipeline and fill
    daemon.step_scheduled(tier_override="tier_10k", now_override=now_utc)
    buy_ord = next(o for o in store.get_active_orders(side=OrderSide.BUY) if o["symbol"] == "NVDA")
    gw.emit_push(
        BrokerOrderUpdate(
            broker_order_id=buy_ord["broker_order_id"],
            symbol="NVDA",
            side=OrderSide.BUY,
            order_type="LIMIT",
            status=OrderStatus.FILLED,
            raw_status="FILLED_ALL",
            qty=buy_ord["shares"],
            price=141.0,
            filled_shares=buy_ord["shares"],
            avg_fill_price=141.0,
            remark=buy_ord["client_order_id"],
        )
    )
    pos = store.get_positions()["NVDA"]
    assert pos.broker_stop_order_id is not None

    # 2. Force Daily Time-Barrier SELL submission by setting days_held = time_stop_trading_days - 1 on next trading day
    pos.days_held = settings.strategy_cfg.exit_models.time_stop_trading_days - 1
    pos.metadata["last_swing_date"] = "2026-11-25"
    store.upsert_position(pos)

    # Advance to Black Friday 2026-11-27 early-close EOD window (12:45 ET) with flat bar at $141.05 (< +0.25R)
    t_sell = datetime(2026, 11, 27, 12, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    for sym_k in ("QQQ", "SPY", "NVDA", "MSFT"):
        last_c = gw.bars_15m[sym_k][-1].close
        gw.bars_1d[sym_k].append(
            Bar(sym_k, datetime(2026, 11, 25, 5, 0, tzinfo=timezone.utc), last_c - 0.5, last_c + 0.5, last_c - 0.5, last_c, 20_000_000.0)
        )
        t_fri_bar = datetime(2026, 11, 27, 12, 15, tzinfo=ET_TZ).astimezone(timezone.utc)
        flat_px = 141.05 if sym_k == "NVDA" else last_c
        gw.bars_15m[sym_k].append(
            Bar(sym_k, t_fri_bar, flat_px, flat_px + 0.15, flat_px - 0.15, flat_px, 2_000_000.0)
        )

    daemon.step_scheduled(tier_override="tier_10k", now_override=t_sell)
    sell_ord = next(o for o in store.get_active_orders(side=OrderSide.SELL) if o["symbol"] == "NVDA")
    # Old protective stop was cancelled to unlock shares for the SELL limit order
    assert store.get_positions()["NVDA"].broker_stop_order_id is None

    # 3. After exit_order_ttl_seconds (60s+) with 0 fill, SELL expires AND protective stop is re-armed!
    gw.protective_stops.clear()
    daemon.reconcile_open_orders(now=t_sell + timedelta(seconds=75))
    expired_sell = store.get_order(sell_ord["client_order_id"])
    assert expired_sell is not None
    assert expired_sell["status"] == OrderStatus.EXPIRED.value
    rearmed_pos = store.get_positions()["NVDA"]
    assert rearmed_pos.broker_stop_order_id is not None
    assert "NVDA" in gw.protective_stops
