from __future__ import annotations

import logging
import math
import os
from datetime import date, datetime, time, timezone
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from zy_quant.gateway.alpaca_adapter import build_causal_partial_1d_bar
from zy_quant.intel.market_hours import (
    ET_TZ,
    daily_bar_session_date,
    is_trading_day,
    session_close_time,
)
from zy_quant.intel.watchlist_scorer import SwingWatchlistScorer
from zy_quant.models import (
    Bar,
    EarningsEvent,
    ExitReason,
    OpenPosition,
    OrderSide,
    OrderStatus,
    PipelinePhase,
    QuoteSnapshot,
    RegimeLight,
)
from zy_quant.risk.mandate_gate import (
    is_treasury_sweep_position,
    is_treasury_sweep_symbol,
)
from zy_quant.strategy.indicators import compute_wilder_atr_series
from zy_quant.strategy.signals_swing import (
    DailySwingSignalEngine,
    build_strictly_causal_daily_series,
)

if TYPE_CHECKING:
    from zy_quant.runtime.daemon import TradingDaemon

logger = logging.getLogger(__name__)


def resolve_swing_phase(now_utc: datetime) -> PipelinePhase:
    """
    Maps a UTC timestamp onto the deterministic 4-Phase US Daily Swing DAG (`ET_TZ`):
      1. `PRE_OPEN_SYNC`         : 09:15 - 09:30 ET
      2. `OPEN_GAP_GUARD`        : 09:30 - 09:50 ET
      3. `IDLE_GTC_ARMED`        : 09:50 - (close - 25m) ET
      4. `EOD_DECISION_WINDOW`   : (close - 25m) - close ET (15:35-16:00 normal / 12:35-13:00 early-close)
      5. `POST_CLOSE_SETTLEMENT` : close - (close + 20m) ET (16:00-16:20 normal / 13:00-13:20 early-close)
      6. `MARKET_CLOSED`         : off-hours, weekends, and NYSE holidays
    """
    ref = now_utc if now_utc.tzinfo is not None else now_utc.replace(tzinfo=timezone.utc)
    now_et = ref.astimezone(ET_TZ)
    d = now_et.date()
    if not is_trading_day(d):
        return PipelinePhase.MARKET_CLOSED

    hm = now_et.hour * 60 + now_et.minute
    close_t = session_close_time(d)
    close_m = close_t.hour * 60 + close_t.minute

    if (9 * 60 + 15) <= hm < (9 * 60 + 30):
        return PipelinePhase.PRE_OPEN_SYNC
    if (9 * 60 + 30) <= hm < (9 * 60 + 50):
        return PipelinePhase.OPEN_GAP_GUARD
    if (9 * 60 + 50) <= hm < (close_m - 25):
        return PipelinePhase.IDLE_GTC_ARMED
    if (close_m - 25) <= hm < close_m:
        return PipelinePhase.EOD_DECISION_WINDOW
    if close_m <= hm < (close_m + 2):
        return PipelinePhase.IDLE_GTC_ARMED
    if (close_m + 2) <= hm <= (close_m + 180):
        return PipelinePhase.POST_CLOSE_SETTLEMENT
    return PipelinePhase.MARKET_CLOSED


def _compute_phase_aware_sleep_minutes(
    now_et: datetime,
    phase: PipelinePhase,
    in_flight: int,
    has_frac: bool,
) -> int:
    """
    Clamps scheduler sleep duration to the next upcoming phase boundary so `IDLE_GTC_ARMED`,
    `MARKET_CLOSED`, or `OPEN_GAP_GUARD` NEVER overshoots `PRE_OPEN_SYNC`, `EOD_DECISION_WINDOW`,
    or `POST_CLOSE_SETTLEMENT` (`close + 2m`)!
    """
    if in_flight > 0:
        return 1
    d = now_et.date()
    if not is_trading_day(d):
        return 15
    hm = now_et.hour * 60 + now_et.minute
    close_t = session_close_time(d)
    close_m = close_t.hour * 60 + close_t.minute
    pre_open_m = 9 * 60 + 15
    open_m = 9 * 60 + 30
    eod_start_m = close_m - 25
    post_close_m = close_m + 2

    if hm < pre_open_m:
        return max(1, min(15, pre_open_m - hm))
    if hm < open_m:
        return max(1, min(5, open_m - hm))
    if hm < eod_start_m:
        base = 15 if has_frac else 20
        return max(1, min(base, eod_start_m - hm))
    if hm < post_close_m:
        return max(1, min(5, post_close_m - hm))
    return 15


class DailySwingPipeline:
    """
    Deterministic, SQLite-checkpointed 4-Phase Daily Swing Execution Pipeline (`swing_1d`).
    Replaces continuous 3-minute intraday polling with idempotent phase execution.
    """

    def __init__(self, daemon: "TradingDaemon") -> None:
        self.daemon = daemon
        self.swing_engine = DailySwingSignalEngine(
            entry_cfg=daemon.settings.strategy_cfg.entry,
            regime_cfg=daemon.settings.strategy_cfg.regime,
            swing_cfg=daemon.settings.strategy_cfg.swing,
        )
        self.swing_scorer = SwingWatchlistScorer(
            cfg=daemon.settings.watchlist_cfg,
            swing_cfg=daemon.settings.strategy_cfg.swing,
        )

    def heal_overnight_gtc_stops(
        self, now_utc: datetime, already_reconciled: bool = False
    ) -> List[str]:
        """
        GTC Stop-Audit Healer (`PRE_OPEN_SYNC` & `POST_CLOSE_SETTLEMENT`):
          - Distinguishes `FILLED` stops (`dealt_qty > 0`, already settled by `reconcile_open_orders`)
            from exchange ex-dividend / 90-day `CANCELLED / EXPIRED / FAILED` `0`-fill GTC stops!
          - Guards against transient broker `sync_open_orders` rate-limit/RPC failures (`last_order_sync_ok`)
            so an existing live `GTC STOP` is NEVER duplicated or wiped to `None`!
        """
        healed: List[str] = []
        d = self.daemon
        has_acc = d.gateway.has_target_account()
        broker_map = {}
        order_sync_ok = True
        if has_acc:
            if not already_reconciled:
                d.reconcile_open_orders(now=now_utc)
            synced_orders = d.gateway.sync_open_orders(refresh_cache=False)
            order_sync_ok = bool(getattr(d.gateway, "last_order_sync_ok", True))
            for upd in synced_orders:
                broker_map[upd.broker_order_id] = upd

        daemon_cfg = d.settings.strategy_cfg.daemon
        sweep_sym = d.settings.strategy_cfg.cash_sweep.symbol
        for sym, pos in d.store.get_positions().items():
            if is_treasury_sweep_position(pos, sweep_sym):
                if pos.stop_order_type != "TREASURY_SWEEP" or pos.broker_stop_order_id != "SWEEP-NO-STOP":
                    pos.stop_order_type = "TREASURY_SWEEP"
                    pos.broker_stop_order_id = "SWEEP-NO-STOP"
                    pos.initial_stop = 0.0
                    pos.current_stop = 0.0
                    d.store.upsert_position(pos)
                continue
            if pos.shares < 1.0:
                expected_frac_id = f"SIM-CLIENT-FRAC-STOP-{sym}"
                if pos.stop_order_type != "CLIENT_FRAC_RTH" or pos.broker_stop_order_id != expected_frac_id:
                    pos.stop_order_type = "CLIENT_FRAC_RTH"
                    pos.broker_stop_order_id = expected_frac_id
                    d.store.upsert_position(pos)
                    healed.append(f"{sym}: armed client-side RTH fractional stop ({pos.shares} sh @ ${pos.current_stop:.2f})")
                continue

            if not daemon_cfg.place_server_side_stop:
                continue

            needs_rearm = False
            prior_confirmed_terminal = False
            expected_whole_qty = float(math.floor(pos.shares))
            oid = pos.broker_stop_order_id

            if not oid:
                needs_rearm = True
                prior_confirmed_terminal = True
            elif has_acc and (
                getattr(d.gateway, "trd_env_name", "SIMULATE") == "REAL"
                or bool(getattr(d.gateway, "supports_paper_gtc_stops", False))
            ):
                if not order_sync_ok:
                    # Transient RPC/rate-limit failure on `order_list_query`: NEVER assume `oid` vanished!
                    logger.warning("Skipping GTC stop re-arm audit for %s (oid=%s): order_list_query RPC unhealthy", sym, oid)
                    continue
                b_upd = broker_map.get(oid)
                if b_upd is None:
                    # Missing from today/open order list -> pass `oid` so gateway cancels/verifies before placing!
                    needs_rearm = True
                elif b_upd.status in (OrderStatus.CANCELLED, OrderStatus.EXPIRED, OrderStatus.FAILED):
                    needs_rearm = True
                    prior_confirmed_terminal = True
                elif abs(b_upd.qty - expected_whole_qty) > 1e-5 or (
                    b_upd.price > 0 and abs(b_upd.price - round(pos.current_stop, 2)) > max(0.03, pos.current_stop * 0.006)
                ):
                    new_oid = d._place_stop_order(sym, pos.shares, pos.current_stop, oid)
                    stop_ok = bool(getattr(d.gateway, "last_stop_sync_ok", True))
                    with d._order_lock:
                        after_h = d.store.get_positions().get(sym)
                        if after_h is not None and abs(after_h.shares - pos.shares) < 1e-5 and new_oid and stop_ok:
                            d._record_replaced_stop_oid(after_h, oid, new_oid)
                            after_h.broker_stop_order_id = new_oid
                            after_h.stop_order_type = f"GTC_{daemon_cfg.server_stop_order_type}"
                            d.store.upsert_position(after_h)
                            healed.append(f"{sym}: synced GTC stop -> {expected_whole_qty:.0f} sh @ ${after_h.current_stop:.2f}")
                    continue

            if needs_rearm:
                existing_ref = None if prior_confirmed_terminal else oid
                new_oid = d._place_stop_order(sym, pos.shares, pos.current_stop, existing_ref)
                stop_ok = bool(getattr(d.gateway, "last_stop_sync_ok", True))
                with d._order_lock:
                    after_r = d.store.get_positions().get(sym)
                    if after_r is None or abs(after_r.shares - pos.shares) > 1e-5:
                        continue
                    if new_oid and stop_ok and (prior_confirmed_terminal or new_oid != oid):
                        d._record_replaced_stop_oid(after_r, oid, new_oid)
                        after_r.broker_stop_order_id = new_oid
                        after_r.stop_order_type = f"GTC_{daemon_cfg.server_stop_order_type}"
                        d.store.upsert_position(after_r)
                        healed.append(
                            f"{sym}: re-armed server-side GTC stop ({expected_whole_qty:.0f} sh @ ${after_r.current_stop:.2f}, oid={new_oid})"
                        )
                    elif prior_confirmed_terminal and after_r.broker_stop_order_id is not None and not stop_ok:
                        after_r.broker_stop_order_id = None
                        d.store.upsert_position(after_r)

        return healed

    @staticmethod
    def _needs_client_stop_watch(
        pos: OpenPosition,
        has_acc: bool,
        trd_env_name: str,
        supports_paper_gtc_stops: bool = False,
    ) -> bool:
        """
        True whenever a position lacks a live broker-hosted server-side GTC STOP:
          - `< 1.0 sh` fractional lots (unsupported by US server-side GTC STOP)
          - Unarmed whole-share positions (`not pos.broker_stop_order_id`)
          - `SIM-*` / `PAPER-*` non-exchange stop IDs
        """
        if is_treasury_sweep_position(pos):
            return False
        if pos.shares < 1.0:
            return True
        oid = str(pos.broker_stop_order_id or "")
        if not oid or oid.startswith(("SIM-", "PAPER-")):
            return True
        return not (has_acc and (trd_env_name == "REAL" or supports_paper_gtc_stops))

    def _server_paper_gtc_supported(self) -> bool:
        return bool(getattr(self.daemon.gateway, "supports_paper_gtc_stops", False))

    def execute_fractional_client_stops(self, now_utc: datetime) -> List[str]:
        """
        Executes client-side RTH stop exits for `< 1.0 sh` fractional positions and any unarmed /
        simulated whole-share positions lacking a live server-side `GTC STOP`.
        """
        d = self.daemon
        triggered: List[str] = []
        has_acc = d.gateway.has_target_account()
        trd_env_name = getattr(d.gateway, "trd_env_name", "SIMULATE")
        paper_gtc = self._server_paper_gtc_supported()
        sweep_sym = d.settings.strategy_cfg.cash_sweep.symbol
        active_tier_key = d.settings.active_tier_key
        tier = d.settings.tiers_cfg.get_active(active_tier_key)

        today_et = now_utc.astimezone(ET_TZ).date()
        for sym, pos in list(d.store.get_positions().items()):
            if is_treasury_sweep_position(pos, sweep_sym):
                continue
            if not self._needs_client_stop_watch(pos, has_acc, trd_env_name, paper_gtc):
                continue
            if d.store.get_active_orders(side=OrderSide.SELL, symbol=sym):
                continue

            entry_utc = (
                pos.entry_time.replace(tzinfo=timezone.utc)
                if pos.entry_time.tzinfo is None
                else pos.entry_time.astimezone(timezone.utc)
            )
            raw_15m = d.market_data.get_bars(sym, timeframe="15m", days=2)
            today_15m = [
                b
                for b in raw_15m
                if b.timestamp.astimezone(ET_TZ).date() == today_et and b.timestamp >= entry_utc
            ]
            q = d.market_data.get_quote(sym)
            if today_15m:
                # Inspect the minimum low across ALL post-entry RTH bars today so intrabar breaches
                # during a prior 15m sleep interval are never missed!
                session_low = min(b.low for b in today_15m)
                low_px = min(session_low, q.last_price) if q else session_low
                open_px = today_15m[0].open
                live_mark_px = q.bid if (q and q.bid > 0) else today_15m[-1].close
            elif q is not None:
                low_px = q.last_price
                open_px = q.last_price
                live_mark_px = q.bid if q.bid > 0 else q.last_price
            else:
                continue

            if low_px > pos.current_stop:
                continue

            paper_fill_px = round(min(open_px, pos.current_stop) if open_px < pos.current_stop else pos.current_stop, 2)
            # Marketable limit sell price: anchor to live bid/mark (never submit limit $20 above crashing market!)
            marketable_sell_px = round(
                min(live_mark_px, paper_fill_px) * (1.0 - max(5.0, tier.order_protection_bps) / 10000.0),
                2,
            )
            reason = ExitReason.CHANDELIER_TRAIL if pos.current_stop > pos.entry_price else ExitReason.INITIAL_ATR_STOP
            cid = f"FRACSTOP-{sym}-{now_utc.strftime('%Y%m%d%H%M%S')}"
            note = f"Client-side RTH stop hit (stop=${pos.current_stop:.2f}, mkt=${live_mark_px:.2f})"
            plan_meta = {
                "symbol": sym,
                "entry_price": pos.entry_price,
                "risk_per_share": pos.risk_per_share,
                "setup": pos.setup,
                "entry_time": pos.entry_time.isoformat(),
                "exit_reason": reason.value,
                "is_scale_out": False,
                "tier_key": active_tier_key,
            }
            if not d.store.record_order_intent(
                cid, sym, OrderSide.SELL, pos.shares, marketable_sell_px, note, plan_meta=plan_meta, created_at=now_utc
            ):
                continue

            if has_acc:
                oid = d.gateway.place_limit_order(sym, OrderSide.SELL, pos.shares, marketable_sell_px, remark=cid)
                if d._mark_order_submitted_safely(cid, oid, f"{note} | Broker rejected fractional SELL"):
                    triggered.append(f"{sym} SUBMITTED fractional stop ({pos.shares} sh @ limit ${marketable_sell_px:.2f})")
            else:
                d._settle_paper_local_sell(cid, sym, pos, pos.shares, paper_fill_px, reason.value, active_tier_key, tier)
                triggered.append(f"{sym} fractional stop filled ({pos.shares} sh @ ${paper_fill_px:.2f})")

        return triggered

    def _fetch_260d_universe(self, symbols: List[str]) -> Dict[str, List[Bar]]:
        d = self.daemon
        min_bars = d.settings.strategy_cfg.swing.min_daily_history_bars
        cal_days = max(380, int(min_bars * 1.55))
        all_syms = list(dict.fromkeys(["QQQ", "SPY", *symbols]))
        alpaca_ready = hasattr(d.market_data, "has_credentials") and bool(
            getattr(d.market_data, "has_credentials")()
        )
        bar_cache = getattr(d.market_data, "bar_cache", None)
        wide_cached = bar_cache is not None and bar_cache.stats().get("distinct_symbols", 0) >= 20

        if hasattr(d.market_data, "get_bars_batch") and (alpaca_ready or wide_cached):
            return d.market_data.get_bars_batch(all_syms, timeframe="1d", days=cal_days)  # type: ignore[attr-defined]
        return {s: d.market_data.get_bars(s, timeframe="1d", days=cal_days) for s in all_syms}

    def run_phase(
        self,
        phase: PipelinePhase,
        now_utc: Optional[datetime] = None,
        tier_override: Optional[str] = None,
        force_rerun: bool = False,
        check_edgar: bool = False,
    ) -> Dict[str, Any]:
        """Executes a single deterministic phase of the 4-Phase Daily Swing DAG."""
        d = self.daemon
        now = now_utc or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now_et = now.astimezone(ET_TZ)
        trading_date_iso = now_et.date().isoformat()
        tier_key = tier_override or d.settings.active_tier_key
        tier = d.settings.tiers_cfg.get_active(tier_key)

        if not d.gateway.is_connected() and hasattr(d.gateway, "connect"):
            d.gateway.connect()
        has_acc = d.gateway.has_target_account()

        order_events: List[str] = []
        if has_acc:
            order_events.extend(d.reconcile_open_orders(now=now))

        # Idempotent checkpoint guard for once-per-day phases
        checkpointed_phases = {
            PipelinePhase.PRE_OPEN_SYNC,
            PipelinePhase.OPEN_GAP_GUARD,
            PipelinePhase.EOD_DECISION_WINDOW,
            PipelinePhase.POST_CLOSE_SETTLEMENT,
        }
        if (
            phase in checkpointed_phases
            and not force_rerun
            and d.store.has_completed_pipeline_phase(trading_date_iso, phase.value)
        ):
            trd_env_now = getattr(d.gateway, "trd_env_name", "SIMULATE")
            frac_exits = (
                self.execute_fractional_client_stops(now)
                if phase in (PipelinePhase.OPEN_GAP_GUARD, PipelinePhase.IDLE_GTC_ARMED)
                else []
            )
            in_flight = len(d.store.get_active_orders())
            needs_watch = any(
                self._needs_client_stop_watch(p, has_acc, trd_env_now, self._server_paper_gtc_supported())
                for p in d.store.get_positions().values()
            )
            next_sleep = _compute_phase_aware_sleep_minutes(now_et, phase, in_flight, needs_watch)
            self._emit_active_heartbeat(
                now=now,
                phase=phase,
                trading_date_iso=trading_date_iso,
                next_sleep_minutes=next_sleep,
            )
            return {
                "trading_date": trading_date_iso,
                "phase": phase.value,
                "already_completed": True,
                "order_events": order_events,
                "entries": [],
                "exits": frac_exits,
                "in_flight_orders": in_flight,
                "next_sleep_minutes": next_sleep,
            }

        summary: Dict[str, Any] = {
            "trading_date": trading_date_iso,
            "phase": phase.value,
            "already_completed": False,
            "order_events": order_events,
            "entries": [],
            "exits": [],
        }

        scan_pool = d._select_quota_safe_universe()
        pool_syms = [u.symbol for u in scan_pool]

        if phase == PipelinePhase.PRE_OPEN_SYNC:
            rem_tok_h = getattr(d.gateway, "refresh_token_hours_remaining", lambda: None)()
            if rem_tok_h is not None and rem_tok_h <= 48.0:
                d.notifier.send(
                    "Schwab OAuth Token Renewal Due",
                    f"Refresh token expires in {rem_tok_h:.1f}h — run `zy-quant auth schwab` soon.",
                    level="WARN",
                )
                summary["token_renewal_warning_hours"] = rem_tok_h
            if has_acc:
                broker_pos = d.gateway.get_open_positions()
                if getattr(d.gateway, "last_position_sync_ok", True):
                    summary["reconciliation"] = d.store.reconcile_broker_positions(broker_pos)
                    d._normalize_sweep_positions_if_any()
            self._fetch_260d_universe(pool_syms)
            if hasattr(d.market_data, "calibrate_sip_iex_volume_ratios"):
                d.market_data.calibrate_sip_iex_volume_ratios(pool_syms)  # type: ignore[attr-defined]
            earn_events = d.earnings_feed.get_upcoming_events(
                symbols=pool_syms, ref_day=now_et.date(), allow_network=(d.bar_cache is not None)
            )
            healed = self.heal_overnight_gtc_stops(now, already_reconciled=True)
            in_flight = len(d.store.get_active_orders())
            has_frac = any(p.shares < 1.0 for p in d.store.get_positions().values())
            summary["gtc_healed"] = healed
            summary["upcoming_earnings_count"] = len(earn_events)
            summary["next_sleep_minutes"] = _compute_phase_aware_sleep_minutes(now_et, phase, in_flight, has_frac)
            d.store.record_pipeline_phase(trading_date_iso, phase.value, "COMPLETED", summary)

        elif phase == PipelinePhase.OPEN_GAP_GUARD:
            trd_env_now = getattr(d.gateway, "trd_env_name", "SIMULATE")
            frac_exits = self.execute_fractional_client_stops(now)
            healed = self.heal_overnight_gtc_stops(now, already_reconciled=True)
            summary["exits"] = frac_exits
            summary["gtc_healed"] = healed
            in_flight = len(d.store.get_active_orders())
            needs_watch = any(
                self._needs_client_stop_watch(p, has_acc, trd_env_now, self._server_paper_gtc_supported())
                for p in d.store.get_positions().values()
            )
            summary["next_sleep_minutes"] = _compute_phase_aware_sleep_minutes(now_et, phase, in_flight, needs_watch)
            d.store.record_pipeline_phase(trading_date_iso, phase.value, "COMPLETED", summary)

        elif phase == PipelinePhase.IDLE_GTC_ARMED:
            trd_env_now = getattr(d.gateway, "trd_env_name", "SIMULATE")
            frac_exits = self.execute_fractional_client_stops(now)
            summary["exits"] = frac_exits
            in_flight = len(d.store.get_active_orders())
            needs_watch = any(
                self._needs_client_stop_watch(p, has_acc, trd_env_now, self._server_paper_gtc_supported())
                for p in d.store.get_positions().values()
            )
            summary["next_sleep_minutes"] = _compute_phase_aware_sleep_minutes(now_et, phase, in_flight, needs_watch)

        elif phase == PipelinePhase.EOD_DECISION_WINDOW:
            eod_out = self._execute_eod_decision_dag(
                now, now_et.date(), tier_key, tier, pool_syms, check_edgar, force_rerun=force_rerun
            )
            summary.update(eod_out)
            # Only latch EOD_DECISION_WINDOW as COMPLETED once all required exits are filled/settled
            # AND Kill-Switch is not holding entries/sweep pending!
            if summary.get("eod_all_exits_settled", True) and not summary.get("halted", False):
                d.store.record_pipeline_phase(trading_date_iso, phase.value, "COMPLETED", summary)
            else:
                summary["next_sleep_minutes"] = 1

        elif phase == PipelinePhase.POST_CLOSE_SETTLEMENT:
            # Cancel any dangling DAY limit orders left unfilled past market close (with fill-race re-poll)
            cancelled_day: List[str] = []
            for ord_row in d.store.get_active_orders():
                cid = str(ord_row["client_order_id"])
                b_oid = str(ord_row.get("broker_order_id") or "")
                cancel_ok = True
                if b_oid and has_acc:
                    cancel_ok = d.gateway.cancel_order(b_oid)
                    for upd in d.gateway.sync_open_orders(refresh_cache=True):
                        if upd.broker_order_id == b_oid:
                            d.on_broker_order_update(upd)
                with d._order_lock:
                    fresh = d.store.get_order(cid)
                    if fresh and fresh["status"] != OrderStatus.FILLED.value and (cancel_ok or not has_acc):
                        f_sh = float(fresh.get("filled_shares") or 0.0)
                        d.store.update_order_status(
                            cid,
                            status=OrderStatus.CANCELLED if f_sh > 0.0 else OrderStatus.EXPIRED,
                            reason=f"{fresh.get('reason') or ''} | Post-close settlement sweep".strip(" |"),
                        )
                        cancelled_day.append(cid)

            self._fetch_260d_universe(pool_syms)
            if has_acc:
                order_events.extend(d.reconcile_open_orders(now=now))
                broker_pos = d.gateway.get_open_positions()
                if getattr(d.gateway, "last_position_sync_ok", True):
                    summary["post_close_reconciliation"] = d.store.reconcile_broker_positions(broker_pos)
                    d._normalize_sweep_positions_if_any()
            healed = self.heal_overnight_gtc_stops(now, already_reconciled=True)

            trd_env_name = getattr(d.gateway, "trd_env_name", "SIMULATE")
            open_pos = d.store.get_positions()
            if has_acc and trd_env_name == "REAL":
                acct = d.gateway.get_account_summary()
                equity_usd = float(acct.get("equity_usd", 0.0))
                cash_usd = float(acct.get("cash_usd", 0.0))
                ledger_check = {
                    "ok": True,
                    "mode": "REAL_CASH_PLUS",
                    "cash_usd": cash_usd,
                    "fund_assets_usd": acct.get("fund_assets_usd", 0.0),
                }
            else:
                ledger_check = d.store.reconcile_stateful_ledger(tier_key, tier.reference_equity_usd)
                if not ledger_check["ok"]:
                    d.notifier.send(
                        "Ledger Arithmetic Drift Alert",
                        f"Tier {tier_key} drift=${ledger_check['drift_usd']:+.4f} exceeds tolerance",
                        level="ERROR",
                    )
                cash_usd = float(ledger_check["virtual_cash_usd"])
                mkt_val = sum(
                    p.shares * float(p.metadata.get("last_mark_price") or p.entry_price)
                    for p in open_pos.values()
                )
                equity_usd = cash_usd + mkt_val

            sweep_sym_cfg = d.settings.strategy_cfg.cash_sweep.symbol
            heat = d.risk_gate.get_portfolio_heat_snapshot(open_pos, equity_usd, sweep_symbol=sweep_sym_cfg)
            d.store.record_daily_nav_snapshot(
                trading_date_iso=trading_date_iso,
                trd_env=trd_env_name,
                tier_key=tier_key,
                equity_usd=equity_usd,
                cash_usd=cash_usd,
                accrued_sweep_yield_usd=0.0,
                principal_heat_pct=heat.principal_heat_pct,
                open_drawdown_heat_pct=heat.open_drawdown_heat_pct,
                open_positions_count=len(open_pos),
            )
            gtc_covered = all(
                is_treasury_sweep_position(p, sweep_sym_cfg)
                or (p.shares < 1.0)
                or bool(p.broker_stop_order_id)
                for p in open_pos.values()
            )
            d.notifier.send(
                "Daily Swing Settlement Digest",
                f"[{trading_date_iso}] NAV=${equity_usd:,.2f} (Cash=${cash_usd:,.2f}), "
                f"Positions={len(open_pos)}, Heat={heat.principal_heat_pct:.2f}%, GTC_OK={gtc_covered}",
            )
            summary["cancelled_dangling_orders"] = cancelled_day
            summary["gtc_healed"] = healed
            summary["gtc_coverage_100pct"] = gtc_covered
            summary["ledger_reconciliation"] = ledger_check
            summary["portfolio_heat"] = {
                "principal_heat_pct": heat.principal_heat_pct,
                "open_drawdown_heat_pct": heat.open_drawdown_heat_pct,
            }
            summary["next_sleep_minutes"] = 15
            d.store.record_pipeline_phase(trading_date_iso, phase.value, "COMPLETED", summary)

        else:
            in_flight = len(d.store.get_active_orders())
            has_frac = any(p.shares < 1.0 for p in d.store.get_positions().values())
            summary["next_sleep_minutes"] = _compute_phase_aware_sleep_minutes(now_et, phase, in_flight, has_frac)

        self._emit_active_heartbeat(
            now=now,
            phase=phase,
            trading_date_iso=trading_date_iso,
            next_sleep_minutes=summary.get("next_sleep_minutes"),
        )
        return summary

    def _emit_active_heartbeat(
        self,
        now: datetime,
        phase: PipelinePhase,
        trading_date_iso: str,
        next_sleep_minutes: Optional[int] = None,
    ) -> None:
        d = self.daemon
        open_pos_now = d.store.get_positions()
        in_flight_now = len(d.store.get_active_orders())
        extra = {
            "strategy_mode": "swing_1d",
            "pipeline_phase": phase.value,
            "trading_date": trading_date_iso,
            "open_positions": len(open_pos_now),
            "in_flight_orders": in_flight_now,
        }
        if hasattr(d, "write_heartbeat"):
            d.write_heartbeat(
                "ACTIVE",
                next_sleep_minutes=next_sleep_minutes,
                extra=extra,
                now_utc=now,
            )
            return
        d.store.set_flag(
            "daemon_heartbeat",
            {
                "state": "ACTIVE",
                "alive": True,
                "pid": os.getpid(),
                "next_sleep_minutes": next_sleep_minutes,
                "broker_provider": d.settings.runtime_cfg.broker_provider,
                "broker_connected": d.gateway.is_connected(),
                "trd_env": getattr(d.gateway, "trd_env_name", "SIMULATE"),
                **extra,
                "timestamp": now.isoformat(),
            },
        )

    def _execute_eod_decision_dag(
        self,
        now_utc: datetime,
        session_date: date,
        tier_key: str,
        tier: Any,
        pool_syms: List[str],
        check_edgar: bool,
        force_rerun: bool = False,
    ) -> Dict[str, Any]:
        """
        Phase 3 (`EOD_DECISION_WINDOW`, `15:35-15:55 ET`):
          (a) Build causal `partial_1d_bar` (`09:30 -> decision_ts`) & evaluate Daily Macro + Breadth Regime
          (b) Step open positions: `BMO` (`T-1`) / `AMC` (`T-0`) Pre-Earnings Cushion, Daily Time-Stop,
              and Chandelier `1d` ATR upward ratchets (syncing Futu `GTC STOP` qty & trigger price)
          (c) Rank 100-stock Daily RS watchlist & evaluate Swing Entry Signals with Portfolio Heat,
              `StoplossGuard` watermark, and 60d Pairwise Correlation vs `open_positions | pending_buy_syms`!
        """
        d = self.daemon
        has_acc = d.gateway.has_target_account()
        open_positions = d.store.get_positions()
        held_syms = list(open_positions.keys())
        all_target_syms = list(dict.fromkeys([*pool_syms, *held_syms]))
        all_with_bench = list(dict.fromkeys(["QQQ", "SPY", *all_target_syms]))

        # Load >= 260 completed daily bars (`<= T-1` enforced by `build_strictly_causal_daily_series`!)
        daily_bars_map = self._fetch_260d_universe(all_target_syms)
        earn_events = d.earnings_feed.get_upcoming_events(
            symbols=all_target_syms, ref_day=session_date, allow_network=(d.bar_cache is not None)
        )

        # Batch-fetch quotes AND 2-day 15m session bars once so all `partial_1d_bar`s share exact OHLCV parity
        # with `hybrid_1545` backtesting without serial per-candidate HTTP requests!
        alpaca_ready = hasattr(d.market_data, "has_credentials") and bool(
            getattr(d.market_data, "has_credentials")()
        )
        bar_cache = getattr(d.market_data, "bar_cache", None)
        wide_cached = bar_cache is not None and bar_cache.stats().get("distinct_symbols", 0) >= 20

        quotes: Dict[str, QuoteSnapshot] = {}
        if alpaca_ready and hasattr(d.market_data, "get_snapshots_batch"):
            quotes = d.market_data.get_snapshots_batch(all_with_bench)  # type: ignore[attr-defined]
        else:
            for s in all_with_bench:
                q_snap = d.market_data.get_quote(s)
                if q_snap is not None:
                    quotes[s] = q_snap

        batch_15m_map: Dict[str, List[Bar]] = {}
        if hasattr(d.market_data, "get_bars_batch") and (alpaca_ready or wide_cached):
            batch_15m_map = d.market_data.get_bars_batch(all_with_bench, timeframe="15m", days=2)  # type: ignore[attr-defined]

        partial_memo: Dict[str, Optional[Bar]] = {}

        def _make_partial_bar(sym_key: str) -> Optional[Bar]:
            if sym_key in partial_memo:
                return partial_memo[sym_key]
            b15 = (
                batch_15m_map[sym_key]
                if sym_key in batch_15m_map
                else d.market_data.get_bars(sym_key, timeframe="15m", days=2)
            )
            v_mult = (
                d.market_data.get_effective_15m_volume_scale(sym_key)  # type: ignore[attr-defined]
                if hasattr(d.market_data, "get_effective_15m_volume_scale")
                else 1.0
            )
            p_bar = build_causal_partial_1d_bar(sym_key, b15, decision_ts_utc=now_utc, volume_scale_mult=v_mult)
            if p_bar is not None:
                partial_memo[sym_key] = p_bar
                return p_bar
            q_s = quotes.get(sym_key)
            if q_s is not None:
                anchor = datetime(session_date.year, session_date.month, session_date.day, 12, 0, tzinfo=timezone.utc)
                fb_bar = Bar(sym_key, anchor, q_s.last_price, q_s.last_price, q_s.last_price, q_s.last_price, max(1.0, q_s.avg_daily_dollar_vol / max(1.0, q_s.last_price)))
                partial_memo[sym_key] = fb_bar
                return fb_bar
            partial_memo[sym_key] = None
            return None

        qqq_partial = _make_partial_bar("QQQ")
        spy_partial = _make_partial_bar("SPY")
        uni_partials: Dict[str, Optional[Bar]] = {s: _make_partial_bar(s) for s in all_target_syms}

        # --- Step (a): Daily Macro & Breadth Regime ---
        regime = self.swing_engine.regime_detector.evaluate_daily(
            qqq_daily=daily_bars_map.get("QQQ", []),
            spy_daily=daily_bars_map.get("SPY", []),
            universe_daily=daily_bars_map,
            as_of_date=session_date,
            qqq_partial_bar=qqq_partial,
            spy_partial_bar=spy_partial,
            universe_partial_bars=uni_partials,
        )
        d.store.set_flag(
            "latest_regime",
            {
                "light": regime.light.value,
                "mode": "swing_1d",
                "qqq_price": round(regime.qqq_price, 2),
                "qqq_vwap": round(regime.qqq_vwap, 2),
                "qqq_sma20": round(regime.qqq_sma20, 2),
                "qqq_sma50": regime.qqq_sma50,
                "qqq_sma200": regime.qqq_sma200,
                "spy_price": round(regime.spy_price, 2),
                "spy_sma50": regime.spy_sma50,
                "spy_sma200": regime.spy_sma200,
                "breadth_above_sma50_pct": regime.breadth_above_sma50_pct,
                "qqq_intraday_return_pct": round(regime.qqq_intraday_return * 100.0, 2),
                "vix_level": round(regime.vix_level, 2),
                "recommended_scan_minutes": regime.recommended_scan_minutes,
                "reason": regime.reason,
                "evaluated_at": regime.evaluated_at.isoformat(),
            },
        )

        # --- Step (b): Step Open Positions (Pre-Earnings Cushion, Time Stop, Chandelier GTC Ratchet) ---
        exits_triggered: List[str] = []
        has_unsettled_exits = False
        sweep_cfg = d.settings.strategy_cfg.cash_sweep
        sweep_sym = (sweep_cfg.symbol or "SGOV").strip().upper()
        open_positions = d.store.get_positions()
        for sym, pos in list(open_positions.items()):
            if is_treasury_sweep_position(pos, sweep_sym):
                q_sw = quotes.get(sym)
                if q_sw is not None and q_sw.last_price > 0:
                    pos.metadata["last_mark_price"] = q_sw.last_price
                    d.store.upsert_position(pos)
                continue
            if d.store.get_active_orders(side=OrderSide.SELL, symbol=sym):
                has_unsettled_exits = True
                continue
            p_bar = _make_partial_bar(sym)
            causal_d = build_strictly_causal_daily_series(
                daily_bars_map.get(sym, []), as_of_date=session_date, partial_today_bar=p_bar
            )
            if not causal_d:
                continue
            atr_1d = compute_wilder_atr_series(causal_d, 14)[-1]
            today_bar = causal_d[-1]
            is_new_day = pos.metadata.get("last_swing_date") != session_date.isoformat()
            pos_en_dt = (
                pos.entry_time.replace(tzinfo=timezone.utc)
                if pos.entry_time.tzinfo is None
                else pos.entry_time.astimezone(timezone.utc)
            )
            pos_en_d = pos_en_dt.astimezone(ET_TZ).date()
            post_entry_bars = [
                b for b in causal_d if daily_bar_session_date(b.timestamp) > pos_en_d
            ]
            if post_entry_bars:
                pos.highest_price = max(pos.highest_price, max(b.high for b in post_entry_bars))
                if is_new_day and len(post_entry_bars) > pos.days_held + 1:
                    pos.days_held = len(post_entry_bars) - 1
            pos.metadata["last_swing_date"] = session_date.isoformat()
            pos.metadata["last_mark_price"] = today_bar.close

            prev_stop = pos.current_stop
            prev_scaled = pos.scaled_out
            prev_be = pos.breakeven_armed
            prev_earn_date = pos.earnings_cushion_applied_date

            action = d.exit_engine.step_daily_position(
                pos=pos,
                daily_bar=today_bar,
                atr_1d=atr_1d,
                tier=tier,
                upcoming_earnings=earn_events.get(sym),
                is_new_day=is_new_day,
            )

            if action.should_exit and action.shares_to_sell > 0:
                is_partial_exit = action.shares_to_sell < pos.shares - 1e-5
                post_scale_stop = pos.current_stop
                applied_earn_date = pos.earnings_cushion_applied_date
                cid = f"EXIT-{sym}-{now_utc.strftime('%Y%m%d%H%M%S')}-{action.reason.value if action.reason else 'X'}"
                exit_plan_meta = {
                    "symbol": sym,
                    "entry_price": pos.entry_price,
                    "risk_per_share": pos.risk_per_share,
                    "setup": pos.setup,
                    "entry_time": pos.entry_time.isoformat(),
                    "exit_reason": action.reason.value if action.reason else "EXIT",
                    "is_scale_out": is_partial_exit,
                    "post_scale_stop": post_scale_stop,
                    "earnings_cushion_date": applied_earn_date,
                    "tier_key": tier_key,
                }
                if d.store.record_order_intent(
                    cid, sym, OrderSide.SELL, action.shares_to_sell, action.exit_price, action.note, plan_meta=exit_plan_meta, created_at=now_utc
                ):
                    if has_acc:
                        has_unsettled_exits = True
                        q_live = quotes.get(sym)
                        live_ref = q_live.bid if (q_live and q_live.bid > 0) else today_bar.close
                        sell_lim_px = round(
                            min(live_ref, action.exit_price) * (1.0 - max(4.0, tier.order_protection_bps) / 10000.0),
                            2,
                        )
                        if d.submit_broker_exit_order(
                            cid=cid,
                            pos=pos,
                            shares_to_sell=action.shares_to_sell,
                            limit_price=sell_lim_px,
                            note=action.note,
                            is_partial_exit=is_partial_exit,
                            prev_stop=prev_stop,
                            prev_scaled_out=prev_scaled,
                            prev_breakeven=prev_be,
                            prev_earnings_date=prev_earn_date,
                        ):
                            exits_triggered.append(f"{sym} SUBMITTED ({action.note})")
                    else:
                        d._settle_paper_local_sell(
                            cid, sym, pos, action.shares_to_sell, action.exit_price, action.reason.value if action.reason else "EXIT", tier_key, tier, now_utc=now_utc
                        )
                        exits_triggered.append(f"{sym} ({action.note})")
            else:
                d.commit_ratcheted_position(pos, prev_stop=prev_stop, prev_breakeven=prev_be)

        # --- Step (c): 100-Stock Daily RS Ranking & Swing Entry Signals ---
        _ = check_edgar  # Preserved for signature compatibility; swing_1d uses zero-divergence price/vol scoring
        scored_candidates = self.swing_scorer.rank_swing_universe(
            quotes=quotes,
            daily_bars_map=daily_bars_map,
            qqq_daily_bars=daily_bars_map.get("QQQ", []),
            regime_light=regime.light,
            as_of_date=session_date,
            earnings_events=earn_events,
            qqq_partial_bar=qqq_partial,
            partial_bars_map=uni_partials,
        )
        d.store.save_watchlist_scores(scored_candidates, prune_stale=True)
        in_memory_rows = [
            {
                "symbol": c.symbol.upper(),
                "sector": c.sector,
                "price": float(c.price),
                "total_score": float(c.total_score),
                "passed_hard_filters": bool(c.passed_hard_filters),
                "filter_reason": c.filter_reason,
                "etf_score": float(c.etf_component_score),
                "inst_score": float(c.institutional_component_score),
                "stability_rs_score": float(c.stability_rs_component_score),
                "big_flow_score": float(c.big_flow_component_score),
                "insider_score": float(c.insider_component_score),
                "rs_vs_qqq": float(c.relative_strength_vs_qqq),
                "big_order_net_usd": float(c.big_order_net_usd),
            }
            for c in sorted(
                scored_candidates,
                key=lambda x: (int(bool(x.passed_hard_filters)), float(x.total_score)),
                reverse=True,
            )
        ]
        top_candidates = self.swing_scorer.select_active_top_n(in_memory_rows)

        entries_placed: List[str] = []
        entries_done_key = f"eod_entries_done_{session_date.isoformat()}"
        is_halted = bool(d.store.get_halt_state().get("halted"))
        should_eval_entries = (not is_halted) and (
            force_rerun or not bool(d.store.get_flag(entries_done_key))
        )
        open_positions = d.store.get_positions()
        trd_env_name = getattr(d.gateway, "trd_env_name", "SIMULATE")
        acct_mode = str(getattr(d.gateway, "account_mode", "") or d.settings.effective_account_mode).upper()
        sweep_ref_px, sweep_bid_px, sweep_ask_px = self._resolve_sweep_quote_prices(
            sweep_sym, quotes, daily_bars_map, session_date, open_positions
        )
        et_day_start_utc = datetime.combine(session_date, time(0, 0), tzinfo=ET_TZ).astimezone(timezone.utc)
        sweep_sold_today = any(
            r.get("status") not in ("REJECTED", "FAILED")
            and not (
                r.get("status") in ("CANCELLED", "EXPIRED")
                and float(r.get("filled_shares") or 0.0) <= 0.0
            )
            for r in d.store.query_orders(
                start_iso=et_day_start_utc.isoformat(), symbol=sweep_sym, side="SELL", limit=50
            )
        )
        remote_raw_settled: Optional[float] = None
        batch_filled_cost_usd = 0.0
        equity = 0.0
        cash = 0.0

        if should_eval_entries:
            active_buys = d.store.get_active_orders(side=OrderSide.BUY)
            in_flight_cash = sum(
                max(0.0, float(o.get("shares") or 0.0) - float(o.get("filled_shares") or 0.0))
                * float(o.get("limit_price") or 0.0)
                for o in active_buys
            )
            if has_acc and trd_env_name == "REAL":
                acct = d.gateway.get_account_summary()
                equity = float(acct.get("equity_usd", 0.0))
                # Schwab `cashAvailableForTrading` (`cash_usd`) already deducts working open BUY reserves!
                cash = max(0.0, float(acct.get("cash_usd", 0.0)))
                if acct_mode == "CASH":
                    remote_raw_settled = float(acct.get("settled_cash_usd", acct["cash_usd"]))
            else:
                v_cash = d.store.get_virtual_cash(tier_key, tier.reference_equity_usd)
                mkt_val = sum(
                    p.shares * float(p.metadata.get("last_mark_price") or p.entry_price)
                    for p in open_positions.values()
                )
                equity = v_cash + mkt_val
                cash = max(0.0, v_cash - in_flight_cash)

        if should_eval_entries and regime.light != RegimeLight.RED:
            pos_scale = (
                1.0
                if regime.light == RegimeLight.GREEN
                else d.settings.strategy_cfg.regime.yellow_position_scale
            )
            pending_buy_syms = {
                str(o["symbol"]).upper()
                for o in active_buys
                if o.get("symbol") and not is_treasury_sweep_symbol(str(o["symbol"]), sweep_sym)
            }

            sweep_pos = open_positions.get(sweep_sym)
            liquidatable_sweep_shares = self._compute_liquidatable_sweep_shares(
                sweep_pos=sweep_pos,
                sweep_sym=sweep_sym,
                session_date=session_date,
                et_day_start_utc=et_day_start_utc,
                acct_mode=acct_mode,
                equity_usd=equity,
            )

            for item in top_candidates:
                sym = str(item["symbol"]).upper()
                if is_treasury_sweep_symbol(sym, sweep_sym) or sym in open_positions or sym in pending_buy_syms:
                    continue
                p_bar = _make_partial_bar(sym)
                sig = self.swing_engine.evaluate_entry(
                    symbol=sym,
                    sector=str(item["sector"]),
                    regime_light=regime.light,
                    watchlist_score=float(item["total_score"]),
                    stock_daily_bars=daily_bars_map.get(sym, []),
                    qqq_daily_bars=daily_bars_map.get("QQQ", []),
                    as_of_date=session_date,
                    partial_today_bar=p_bar,
                    qqq_partial_bar=qqq_partial,
                    recent_earnings=earn_events.get(sym),
                )
                if sig is None:
                    continue

                raw_settled_for_gate: Optional[float] = None
                sizing_cash = max(0.0, cash)
                if acct_mode == "CASH":
                    raw_settled_for_gate = (
                        max(0.0, remote_raw_settled - batch_filled_cost_usd)
                        if remote_raw_settled is not None
                        else d.store.get_settled_virtual_cash(
                            tier_key, tier.reference_equity_usd, session_date.isoformat()
                        )
                    )
                    cur_in_flight = sum(
                        max(0.0, float(o.get("shares") or 0.0) - float(o.get("filled_shares") or 0.0))
                        * float(o.get("limit_price") or 0.0)
                        for o in d.store.get_active_orders(side=OrderSide.BUY)
                    )
                    sizing_cash = min(sizing_cash, max(0.0, raw_settled_for_gate - cur_in_flight))

                sweep_credit_usd = (
                    round(liquidatable_sweep_shares * sweep_bid_px * 0.999, 2)
                    if liquidatable_sweep_shares > 0
                    else 0.0
                )
                plan, plan_status = d.exit_engine.build_swing_position_plan(
                    signal=sig,
                    account_equity_usd=equity,
                    available_cash_usd=sizing_cash + sweep_credit_usd,
                    tier=tier,
                    position_scale=pos_scale,
                )
                if plan is None or plan_status != "APPROVED":
                    continue

                gate_settled_usd = (
                    (raw_settled_for_gate + sweep_credit_usd)
                    if raw_settled_for_gate is not None
                    else None
                )
                gate = d.risk_gate.check_entry(
                    plan=plan,
                    tier=tier,
                    account_equity_usd=equity,
                    open_positions=open_positions,
                    now=now_utc,
                    daily_bars_map=daily_bars_map,
                    as_of_date=session_date,
                    extra_pending_symbols=pending_buy_syms,
                    enforce_swing_heat=True,
                    corr_lookback_days=d.settings.strategy_cfg.swing.correlation_lookback_days,
                    raw_settled_cash_usd=gate_settled_usd,
                    account_mode=acct_mode,
                    sweep_symbol=sweep_sym,
                )
                if not gate.allowed:
                    logger.info("Swing Risk Gate blocked %s: %s", sym, gate.reason)
                    continue

                est_buy_fee = d.fee_model.estimate_leg(
                    plan.shares, plan.entry_price, OrderSide.BUY
                ).total_friction_usd
                req_cash_usd = (
                    plan.shares * plan.limit_price if has_acc else plan.notional_usd
                ) + est_buy_fee

                if req_cash_usd > cash + 1e-6:
                    if liquidatable_sweep_shares <= 0 or sweep_pos is None:
                        continue
                    shortfall = req_cash_usd - cash
                    sh_to_liq = min(
                        liquidatable_sweep_shares,
                        max(1, int(math.ceil(shortfall / max(0.01, sweep_bid_px * 0.999)))),
                    )
                    liq_ok, liq_net_usd, liq_msg = self._liquidate_treasury_sweep_shares(
                        sweep_sym=sweep_sym,
                        sweep_pos=sweep_pos,
                        shares_to_sell=float(sh_to_liq),
                        bid_price=sweep_bid_px,
                        now_utc=now_utc,
                        session_date=session_date,
                        tier_key=tier_key,
                        tier=tier,
                        has_acc=has_acc,
                    )
                    if not liq_ok:
                        continue
                    cash += liq_net_usd
                    if remote_raw_settled is not None:
                        remote_raw_settled += liq_net_usd
                    liquidatable_sweep_shares = max(0, liquidatable_sweep_shares - sh_to_liq)
                    sweep_sold_today = True
                    exits_triggered.append(liq_msg)
                    open_positions = d.store.get_positions()
                    sweep_pos = open_positions.get(sweep_sym)

                cid = f"SWBUY-{sym}-{session_date.strftime('%Y%m%d')}"
                entry_meta = {
                    "symbol": sym,
                    "sector": plan.sector,
                    "planned_shares": plan.shares,
                    "planned_entry_price": plan.entry_price,
                    "limit_price": plan.limit_price,
                    "initial_stop": plan.initial_stop,
                    "risk_per_share": plan.risk_per_share,
                    "entry_atr_1d": sig.atr_14,
                    "setup": plan.setup.value,
                    "expectancy_r": plan.expectancy_r,
                    "last_bar_ts": sig.timestamp.isoformat(),
                    "tier_key": tier_key,
                }
                if not d.store.record_order_intent(
                    cid, sym, OrderSide.BUY, plan.shares, plan.limit_price, sig.rationale, plan_meta=entry_meta, created_at=now_utc
                ):
                    continue

                if has_acc:
                    b_oid = d.gateway.place_limit_order(
                        sym, OrderSide.BUY, plan.shares, plan.limit_price, remark=cid
                    )
                    if not d._mark_order_submitted_safely(
                        cid, b_oid, f"{sig.rationale} | Broker rejected BUY"
                    ):
                        continue
                    pending_buy_syms.add(sym)
                    ord_after = d.store.get_order(cid)
                    if ord_after and ord_after.get("status") == OrderStatus.FILLED.value:
                        # If a push callback already settled `cid` out of `active_buys`, deduct its cost from `remote_raw_settled`!
                        batch_filled_cost_usd += plan.shares * float(ord_after.get("avg_fill_price") or plan.limit_price) + float(ord_after.get("fee_usd") or 0.0)
                    cash -= plan.shares * plan.limit_price + est_buy_fee
                    entries_placed.append(
                        f"{sym} SUBMITTED x{plan.shares} @ limit ${plan.limit_price:.2f} (oid={b_oid})"
                    )
                    open_positions = d.store.get_positions()
                else:
                    d._settle_paper_local_buy(cid, sym, plan, sig, est_buy_fee, now_utc, tier_key, tier)
                    open_positions = d.store.get_positions()
                    pending_buy_syms.add(sym)
                    cash -= plan.notional_usd + est_buy_fee
                    entries_placed.append(f"{sym} x{plan.shares} @ ${plan.entry_price:.2f}")

        if (
            should_eval_entries
            and not is_halted
            and not bool(d.store.get_halt_state().get("halted"))
            and sweep_cfg.enabled
            and not sweep_sold_today
            and not has_unsettled_exits
        ):
            sweep_entry_msg = self._sweep_idle_cash_to_treasury(
                sweep_sym=sweep_sym,
                ask_price=sweep_ask_px,
                equity_usd=equity,
                cash_usd=cash,
                acct_mode=acct_mode,
                remote_raw_settled=remote_raw_settled,
                batch_filled_cost_usd=batch_filled_cost_usd,
                now_utc=now_utc,
                session_date=session_date,
                tier_key=tier_key,
                tier=tier,
                has_acc=has_acc,
            )
            if sweep_entry_msg:
                entries_placed.append(sweep_entry_msg)
                open_positions = d.store.get_positions()

        is_halted_after = is_halted or bool(d.store.get_halt_state().get("halted"))
        if should_eval_entries and not is_halted_after:
            d.store.set_flag(entries_done_key, {"done": True, "at": now_utc.isoformat()})

        trd_env_now = getattr(d.gateway, "trd_env_name", "SIMULATE")
        active_sells_after = d.store.get_active_orders(side=OrderSide.SELL)
        eod_all_exits_settled = (not has_unsettled_exits) and (len(active_sells_after) == 0)
        in_flight = len(d.store.get_active_orders())
        needs_watch = any(
            self._needs_client_stop_watch(p, has_acc, trd_env_now, self._server_paper_gtc_supported())
            for p in d.store.get_positions().values()
        )
        return {
            "regime": regime.light.value,
            "reason": regime.reason,
            "breadth_above_sma50_pct": regime.breadth_above_sma50_pct,
            "watchlist_refreshed": True,
            "halted": is_halted_after,
            "entries": entries_placed,
            "exits": exits_triggered,
            "eod_all_exits_settled": eod_all_exits_settled,
            "in_flight_orders": in_flight,
            "next_sleep_minutes": _compute_phase_aware_sleep_minutes(
                now_utc.astimezone(ET_TZ), PipelinePhase.EOD_DECISION_WINDOW, in_flight, needs_watch
            ),
        }

    def _resolve_sweep_quote_prices(
        self,
        sweep_sym: str,
        quotes: Dict[str, QuoteSnapshot],
        daily_bars_map: Dict[str, List[Bar]],
        session_date: date,
        open_positions: Dict[str, OpenPosition],
    ) -> tuple[float, float, float]:
        d = self.daemon
        sweep_cfg = d.settings.strategy_cfg.cash_sweep
        q = quotes.get(sweep_sym)
        if q is None and hasattr(d.market_data, "get_quote"):
            try:
                q_cand = d.market_data.get_quote(sweep_sym)
                if q_cand is not None and q_cand.symbol.strip().upper() == sweep_sym:
                    q = q_cand
            except Exception:
                q = None
        if q is not None and q.last_price > 0:
            ref = float(q.last_price)
            bid = float(q.bid) if q.bid and q.bid > 0 else ref
            ask = float(q.ask) if q.ask and q.ask > 0 else ref
            return ref, bid, ask

        d_bars = build_strictly_causal_daily_series(
            daily_bars_map.get(sweep_sym, []), as_of_date=session_date
        )
        if d_bars and d_bars[-1].close > 0:
            ref = float(d_bars[-1].close)
            return ref, round(ref - 0.01, 2), round(ref + 0.01, 2)

        pos = open_positions.get(sweep_sym)
        if pos is not None and pos.entry_price > 0:
            ref = float(pos.metadata.get("last_mark_price") or pos.entry_price)
            return ref, round(ref - 0.01, 2), round(ref + 0.01, 2)

        ref = max(1.0, float(sweep_cfg.default_share_price_usd or 100.30))
        return ref, round(ref - 0.01, 2), round(ref + 0.01, 2)

    def _compute_liquidatable_sweep_shares(
        self,
        sweep_pos: Optional[OpenPosition],
        sweep_sym: str,
        session_date: date,
        et_day_start_utc: datetime,
        acct_mode: str,
        equity_usd: float,
    ) -> int:
        d = self.daemon
        sweep_cfg = d.settings.strategy_cfg.cash_sweep
        if not sweep_cfg.enabled or sweep_pos is None or sweep_pos.shares < 1.0:
            return 0
        if sweep_cfg.require_settled_or_margin and not (acct_mode == "MARGIN" and equity_usd >= 2000.0):
            return 0

        en_dt = sweep_pos.entry_time
        if en_dt.tzinfo is None:
            en_dt = en_dt.replace(tzinfo=timezone.utc)
        en_d = en_dt.astimezone(ET_TZ).date()
        last_buy_iso = str(sweep_pos.metadata.get("last_sweep_buy_date") or "")
        try:
            last_buy_d = date.fromisoformat(last_buy_iso) if last_buy_iso else en_d
        except ValueError:
            last_buy_d = en_d

        bought_today = any(
            r.get("status") not in ("REJECTED", "FAILED")
            and not (
                r.get("status") in ("CANCELLED", "EXPIRED")
                and float(r.get("filled_shares") or 0.0) <= 0.0
            )
            for r in d.store.query_orders(
                start_iso=et_day_start_utc.isoformat(), symbol=sweep_sym, side="BUY", limit=50
            )
        )
        if en_d >= session_date or last_buy_d >= session_date or bought_today:
            return 0
        return int(math.floor(sweep_pos.shares + 1e-6))

    def _liquidate_treasury_sweep_shares(
        self,
        sweep_sym: str,
        sweep_pos: OpenPosition,
        shares_to_sell: float,
        bid_price: float,
        now_utc: datetime,
        session_date: date,
        tier_key: str,
        tier: Any,
        has_acc: bool,
    ) -> tuple[bool, float, str]:
        d = self.daemon
        cid = f"SWEEP-SELL-{sweep_sym}-{session_date.strftime('%Y%m%d')}-{now_utc.strftime('%H%M%S')}"
        sell_lim_px = round(bid_price * (1.0 - max(1.0, min(3.0, tier.order_protection_bps)) / 10000.0), 2)
        exit_meta = {
            "symbol": sweep_sym,
            "sector": "Treasury_ETF",
            "entry_price": sweep_pos.entry_price,
            "risk_per_share": sweep_pos.risk_per_share,
            "setup": "TREASURY_SWEEP",
            "entry_time": sweep_pos.entry_time.isoformat(),
            "exit_reason": "TREASURY_SWEEP_LIQUIDATION",
            "is_scale_out": False,
            "tier_key": tier_key,
        }
        if not d.store.record_order_intent(
            cid,
            sweep_sym,
            OrderSide.SELL,
            shares_to_sell,
            sell_lim_px,
            "Pre-buy Treasury sweep liquidation",
            plan_meta=exit_meta,
            created_at=now_utc,
        ):
            return False, 0.0, ""

        est_sell_fee = d.fee_model.estimate_leg(
            shares_to_sell, bid_price, OrderSide.SELL
        ).total_friction_usd
        net_proceeds_usd = max(0.0, round(shares_to_sell * bid_price - est_sell_fee, 2))

        if has_acc:
            b_oid = d.gateway.place_limit_order(
                sweep_sym, OrderSide.SELL, shares_to_sell, sell_lim_px, remark=cid
            )
            if not d._mark_order_submitted_safely(
                cid, b_oid, "Pre-buy Treasury sweep liquidation | Broker rejected SELL"
            ):
                return False, 0.0, ""
            return (
                True,
                net_proceeds_usd,
                f"{sweep_sym} SUBMITTED SELL x{shares_to_sell:.0f} @ ${sell_lim_px:.2f} (TREASURY_SWEEP_LIQUIDATION)",
            )

        d._settle_paper_local_sell(
            cid,
            sweep_sym,
            sweep_pos,
            shares_to_sell,
            bid_price,
            "TREASURY_SWEEP_LIQUIDATION",
            tier_key,
            tier,
            now_utc=now_utc,
        )
        return (
            True,
            net_proceeds_usd,
            f"{sweep_sym} SELL x{shares_to_sell:.0f} @ ${bid_price:.2f} (TREASURY_SWEEP_LIQUIDATION)",
        )

    def _sweep_idle_cash_to_treasury(
        self,
        sweep_sym: str,
        ask_price: float,
        equity_usd: float,
        cash_usd: float,
        acct_mode: str,
        remote_raw_settled: Optional[float],
        batch_filled_cost_usd: float,
        now_utc: datetime,
        session_date: date,
        tier_key: str,
        tier: Any,
        has_acc: bool,
    ) -> Optional[str]:
        d = self.daemon
        if bool(d.store.get_halt_state().get("halted")):
            logger.warning("Treasury sweep (%s) blocked: emergency Kill-Switch is active.", sweep_sym)
            return None
        sweep_cfg = d.settings.strategy_cfg.cash_sweep
        if not sweep_cfg.enabled or ask_price <= 0 or cash_usd < sweep_cfg.min_sweep_cash_usd:
            return None
        if d.store.get_active_orders(symbol=sweep_sym):
            return None

        reserve_usd = max(0.0, equity_usd * max(0.0, sweep_cfg.reserve_buffer_pct))
        sweepable_cash = max(0.0, cash_usd - reserve_usd)
        if acct_mode == "CASH":
            settled_now = (
                max(0.0, remote_raw_settled - batch_filled_cost_usd)
                if remote_raw_settled is not None
                else d.store.get_settled_virtual_cash(
                    tier_key, tier.reference_equity_usd, session_date.isoformat()
                )
            )
            cur_in_flight = sum(
                max(0.0, float(o.get("shares") or 0.0) - float(o.get("filled_shares") or 0.0))
                * float(o.get("limit_price") or 0.0)
                for o in d.store.get_active_orders(side=OrderSide.BUY)
            )
            sweepable_cash = min(sweepable_cash, max(0.0, settled_now - cur_in_flight - reserve_usd))

        if sweepable_cash < sweep_cfg.min_sweep_cash_usd:
            return None

        buy_lim_px = round(ask_price * (1.0 + max(1.0, min(3.0, tier.order_protection_bps)) / 10000.0), 2)
        shares = int(math.floor(sweepable_cash / max(0.01, buy_lim_px)))
        if shares < 1:
            return None
        est_fee = d.fee_model.estimate_leg(float(shares), ask_price, OrderSide.BUY).total_friction_usd
        while shares > 0 and (shares * buy_lim_px + est_fee) > sweepable_cash + 1e-6:
            shares -= 1
            est_fee = (
                d.fee_model.estimate_leg(float(shares), ask_price, OrderSide.BUY).total_friction_usd
                if shares > 0
                else 0.0
            )
        if shares < 1 or (shares * ask_price) < sweep_cfg.min_sweep_cash_usd:
            return None

        cid = f"SWEEP-BUY-{sweep_sym}-{session_date.strftime('%Y%m%d')}-{now_utc.strftime('%H%M%S')}"
        sweep_meta = {
            "symbol": sweep_sym,
            "sector": "Treasury_ETF",
            "planned_shares": float(shares),
            "planned_entry_price": ask_price,
            "limit_price": buy_lim_px,
            "initial_stop": 0.0,
            "risk_per_share": 0.01,
            "entry_atr_1d": 0.05,
            "setup": "TREASURY_SWEEP",
            "expectancy_r": 0.0,
            "last_bar_ts": now_utc.isoformat(),
            "tier_key": tier_key,
        }
        if not d.store.record_order_intent(
            cid,
            sweep_sym,
            OrderSide.BUY,
            float(shares),
            buy_lim_px,
            f"Idle cash Treasury sweep ({sweep_sym})",
            plan_meta=sweep_meta,
            created_at=now_utc,
        ):
            return None

        if has_acc:
            b_oid = d.gateway.place_limit_order(
                sweep_sym, OrderSide.BUY, float(shares), buy_lim_px, remark=cid
            )
            if not d._mark_order_submitted_safely(
                cid, b_oid, "Idle cash Treasury sweep | Broker rejected BUY"
            ):
                return None
            return f"{sweep_sym} SUBMITTED SWEEP BUY x{shares} @ limit ${buy_lim_px:.2f} (oid={b_oid})"

        d._ensure_sim_virtual_cash_bootstrapped(tier_key)
        d.store.update_order_status(
            cid,
            OrderStatus.FILLED,
            broker_order_id="PAPER-LOCAL",
            fill_price=ask_price,
            avg_fill_price=ask_price,
            fee_usd=est_fee,
            filled_shares=float(shares),
            reconciled_shares=float(shares),
        )
        existing_pos = d.store.get_positions().get(sweep_sym)
        if existing_pos is None:
            sw_pos = OpenPosition(
                symbol=sweep_sym,
                sector="Treasury_ETF",
                shares=float(shares),
                initial_shares=float(shares),
                entry_price=ask_price,
                entry_time=now_utc,
                initial_stop=0.0,
                current_stop=0.0,
                highest_price=ask_price,
                risk_per_share=0.01,
                entry_atr_1d=0.05,
                stop_order_type="TREASURY_SWEEP",
                broker_stop_order_id="SWEEP-NO-STOP",
                setup="TREASURY_SWEEP",
                metadata={
                    "buy_fee_usd": est_fee,
                    "last_mark_price": ask_price,
                    "tier_key": tier_key,
                    "last_sweep_buy_date": session_date.isoformat(),
                },
            )
        else:
            prev_sh = existing_pos.shares
            tot_sh = round(prev_sh + float(shares), 6)
            avg_px = round((prev_sh * existing_pos.entry_price + float(shares) * ask_price) / tot_sh, 4)
            existing_pos.shares = tot_sh
            existing_pos.initial_shares = round(existing_pos.initial_shares + float(shares), 6)
            existing_pos.entry_price = avg_px
            existing_pos.highest_price = max(existing_pos.highest_price, ask_price)
            existing_pos.initial_stop = 0.0
            existing_pos.current_stop = 0.0
            existing_pos.stop_order_type = "TREASURY_SWEEP"
            existing_pos.broker_stop_order_id = "SWEEP-NO-STOP"
            existing_pos.setup = "TREASURY_SWEEP"
            existing_pos.metadata["buy_fee_usd"] = round(
                float(existing_pos.metadata.get("buy_fee_usd") or 0.0) + est_fee, 4
            )
            existing_pos.metadata["last_mark_price"] = ask_price
            existing_pos.metadata["last_sweep_buy_date"] = session_date.isoformat()
            sw_pos = existing_pos
        d.store.upsert_position(sw_pos)
        d._sync_sim_virtual_cash(-(float(shares) * ask_price + est_fee), tier_key, now_utc=now_utc)
        return f"{sweep_sym} SWEEP BUY x{shares} @ ${ask_price:.2f}"

    def run_readonly_scan(
        self,
        now_utc: Optional[datetime] = None,
        check_edgar: bool = False,
        reconcile_orders: bool = False,
    ) -> Dict[str, Any]:
        """
        Read-only market regime + watchlist refresh (`POST /api/scan` & `daemon --once`
        when `MARKET_CLOSED`): never increments `days_held`, never places BUY/SELL orders,
        and never poisons today's `EOD_DECISION_WINDOW` checkpoint in `daily_pipeline_runs`.
        During RTH, constructs strictly causal `partial_1d_bar`s from `[09:30 ET .. now]`
        intraday bars without looking ahead into `session_date`'s `1d` bar.
        """
        d = self.daemon
        now = now_utc or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now_et = now.astimezone(ET_TZ)
        session_date = now_et.date()

        order_events: List[Any] = []
        if reconcile_orders:
            if not d.gateway.is_connected() and hasattr(d.gateway, "connect"):
                d.gateway.connect()
            order_events = d.reconcile_open_orders(now=now) if d.gateway.has_target_account() else []

        scan_pool = d._select_quota_safe_universe()
        pool_syms = [u.symbol for u in scan_pool]
        all_with_bench = list(dict.fromkeys(["QQQ", "SPY", *pool_syms]))
        daily_bars_map = self._fetch_260d_universe(pool_syms)
        earn_events = d.earnings_feed.get_upcoming_events(
            symbols=pool_syms, ref_day=session_date, allow_network=(d.bar_cache is not None)
        )
        _ = check_edgar

        now_m = now_et.hour * 60 + now_et.minute
        close_t = session_close_time(session_date)
        close_m = close_t.hour * 60 + close_t.minute
        is_rth = is_trading_day(session_date) and (9 * 60 + 30) <= now_m < close_m

        qqq_partial: Optional[Bar] = None
        spy_partial: Optional[Bar] = None
        uni_partials: Optional[Dict[str, Optional[Bar]]] = None
        include_completed = False

        if is_rth:
            alpaca_ready = hasattr(d.market_data, "has_credentials") and bool(
                getattr(d.market_data, "has_credentials")()
            )
            bar_cache = getattr(d.market_data, "bar_cache", None)
            wide_cached = bar_cache is not None and bar_cache.stats().get("distinct_symbols", 0) >= 20
            batch_15m_map: Dict[str, List[Bar]] = {}
            if hasattr(d.market_data, "get_bars_batch") and (alpaca_ready or wide_cached):
                batch_15m_map = d.market_data.get_bars_batch(  # type: ignore[attr-defined]
                    all_with_bench, timeframe="15m", days=2
                )

            def _make_ro_partial(sym_key: str) -> Optional[Bar]:
                b15 = (
                    batch_15m_map[sym_key]
                    if sym_key in batch_15m_map
                    else d.market_data.get_bars(sym_key, timeframe="15m", days=2)
                )
                v_mult = (
                    d.market_data.get_effective_15m_volume_scale(sym_key)  # type: ignore[attr-defined]
                    if hasattr(d.market_data, "get_effective_15m_volume_scale")
                    else 1.0
                )
                return build_causal_partial_1d_bar(
                    sym_key, b15, decision_ts_utc=now, volume_scale_mult=v_mult
                )

            qqq_partial = _make_ro_partial("QQQ")
            spy_partial = _make_ro_partial("SPY")
            uni_partials = {s: _make_ro_partial(s) for s in pool_syms}
        else:
            # Include completed `session_date` 1d bars post-close ONLY when today's 1d bars are already settled
            q_bars_ro = daily_bars_map.get("QQQ", [])
            has_today_1d = bool(
                q_bars_ro and daily_bar_session_date(q_bars_ro[-1].timestamp) == session_date
            )
            include_completed = has_today_1d and is_trading_day(session_date) and now_m >= close_m

        regime = self.swing_engine.regime_detector.evaluate_daily(
            qqq_daily=daily_bars_map.get("QQQ", []),
            spy_daily=daily_bars_map.get("SPY", []),
            universe_daily=daily_bars_map,
            as_of_date=session_date,
            qqq_partial_bar=qqq_partial,
            spy_partial_bar=spy_partial,
            universe_partial_bars=uni_partials,
            include_completed_as_of=include_completed,
        )
        cur_phase = resolve_swing_phase(now)
        hb_now = d.store.get_flag("daemon_heartbeat") or {}
        daemon_active_now = str(hb_now.get("state") or "").upper() == "ACTIVE" or (
            hb_now.get("state") is None and bool(hb_now.get("alive"))
        )
        eod_completed_today = d.store.has_completed_pipeline_phase(
            session_date.isoformat(), PipelinePhase.EOD_DECISION_WINDOW.value
        )
        skip_watchlist_write = cur_phase == PipelinePhase.EOD_DECISION_WINDOW and (
            daemon_active_now or not eod_completed_today
        )

        if not skip_watchlist_write:
            d.store.set_flag(
                "latest_regime",
                {
                    "light": regime.light.value,
                    "mode": "swing_1d",
                    "qqq_price": round(regime.qqq_price, 2),
                    "qqq_vwap": round(regime.qqq_vwap, 2),
                    "qqq_sma20": round(regime.qqq_sma20, 2),
                    "qqq_sma50": regime.qqq_sma50,
                    "qqq_sma200": regime.qqq_sma200,
                    "spy_price": round(regime.spy_price, 2),
                    "spy_sma50": regime.spy_sma50,
                    "spy_sma200": regime.spy_sma200,
                    "breadth_above_sma50_pct": regime.breadth_above_sma50_pct,
                    "qqq_intraday_return_pct": round(regime.qqq_intraday_return * 100.0, 2),
                    "vix_level": round(regime.vix_level, 2),
                    "recommended_scan_minutes": regime.recommended_scan_minutes,
                    "reason": regime.reason,
                    "evaluated_at": regime.evaluated_at.isoformat(),
                },
            )
        scored = self.swing_scorer.rank_swing_universe(
            quotes={},
            daily_bars_map=daily_bars_map,
            qqq_daily_bars=daily_bars_map.get("QQQ", []),
            regime_light=regime.light,
            as_of_date=session_date,
            earnings_events=earn_events,
            qqq_partial_bar=qqq_partial,
            partial_bars_map=uni_partials,
            include_completed_as_of=include_completed,
        )
        watchlist_persisted = False
        if scored and not skip_watchlist_write:
            d.store.save_watchlist_scores(scored, prune_stale=True)
            watchlist_persisted = True

        return {
            "trading_date": session_date.isoformat(),
            "phase": cur_phase.value,
            "readonly_scan": True,
            "regime": regime.light.value,
            "reason": regime.reason,
            "breadth_above_sma50_pct": regime.breadth_above_sma50_pct,
            "watchlist_refreshed": watchlist_persisted,
            "watchlist_write_skipped": skip_watchlist_write,
            "scored_count": len(scored),
            "order_events": order_events,
            "entries": [],
            "exits": [],
            "next_sleep_minutes": _compute_phase_aware_sleep_minutes(
                now_et, cur_phase, len(d.store.get_active_orders()), False
            ),
        }

    def run_due_phase(
        self,
        now_utc: Optional[datetime] = None,
        tier_override: Optional[str] = None,
        force_eod_when_closed: bool = False,
        check_edgar: bool = False,
    ) -> Dict[str, Any]:
        now = now_utc or datetime.now(timezone.utc)
        phase = resolve_swing_phase(now)
        if phase == PipelinePhase.MARKET_CLOSED and force_eod_when_closed:
            return self.run_readonly_scan(now_utc=now, check_edgar=check_edgar)
        return self.run_phase(
            phase, now_utc=now, tier_override=tier_override, force_rerun=False, check_edgar=check_edgar
        )
