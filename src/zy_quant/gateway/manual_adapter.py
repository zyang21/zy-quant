from __future__ import annotations

import logging
import math
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional
from zoneinfo import ZoneInfo

from zy_quant.fees import ZinvestUSFeeModel
from zy_quant.gateway.base import BrokerExecutionAdapter
from zy_quant.intel.market_hours import (
    ET_TZ,
    add_trading_days,
    count_trading_days_between,
    daily_bar_session_date,
    is_trading_day,
    session_close_time,
)
from zy_quant.models import (
    BrokerOrderUpdate,
    OpenPosition,
    OrderSide,
    OrderStatus,
    RegimeLight,
)
from zy_quant.risk.mandate_gate import evaluate_pure_portfolio_risk
from zy_quant.strategy.indicators import compute_wilder_atr_series

if TYPE_CHECKING:
    from zy_quant.runtime.daemon import TradingDaemon

logger = logging.getLogger(__name__)
CN_TZ = ZoneInfo("Asia/Shanghai")


class ManualZinvestAdapter(BrokerExecutionAdapter):
    """
    Manual-Assist & Stateful Ledger Bridge for Zinvest Global (`尊嘉金融`, `$1.00/order` flat platform fee):
      - Keeps SQLite (`zy_quant_real.db` or `zy_quant_sim.db`) as the authoritative source of truth
        (`has_target_account() == False` so startup reconciliation never wipes manually recorded holdings).
      - Supports `build_next_open_action_sheet()` (`UTC+8` daytime/evening workflow using strictly completed
        `1d` bars -> `T+1` `09:30 ET` Open tickets, zero `04:40 AM` wake-ups!) and 1-click `record_manual_fill()`.
    """

    def __init__(self, trd_env: str = "SIMULATE", account_mode: str = "CASH") -> None:
        self.trd_env_name = (trd_env or "SIMULATE").strip().upper()
        self.account_mode = (account_mode or "CASH").strip().upper()
        self.is_manual_execution_only: bool = True
        self._order_callback: Optional[Callable[[BrokerOrderUpdate], Any]] = None
        self.last_order_sync_ok: bool = True
        self.last_position_sync_ok: bool = True
        self.last_stop_sync_ok: bool = True

    def connect(self) -> bool:
        return True

    def is_connected(self) -> bool:
        return True

    def close(self) -> None:
        return None

    def has_target_account(self) -> bool:
        # SQLite ledger is authoritative in manual bridge mode; never overwrite from an empty remote API!
        return False

    def register_order_callback(self, callback: Callable[[BrokerOrderUpdate], Any]) -> None:
        self._order_callback = callback

    def get_account_summary(self) -> Dict[str, float]:
        return {"equity_usd": 0.0, "cash_usd": 0.0, "settled_cash_usd": 0.0, "fund_assets_usd": 0.0}

    def get_open_positions(self) -> Dict[str, Dict[str, float]]:
        return {}

    def place_limit_order(
        self, symbol: str, side: OrderSide, shares: float, limit_price: float, remark: str = ""
    ) -> Optional[str]:
        if shares <= 0 or limit_price <= 0:
            return None
        return f"MANUAL-{side.value}-{symbol.upper()}-{int(datetime.now(timezone.utc).timestamp())}"

    def place_or_update_protective_stop(
        self,
        symbol: str,
        shares: float,
        stop_price: float,
        existing_order_id: Optional[str] = None,
        order_mode: str = "STOP",
    ) -> Optional[str]:
        _ = order_mode
        sym = symbol.upper()
        if shares <= 0 or stop_price <= 0:
            return None
        if shares < 1.0:
            return f"SIM-CLIENT-FRAC-STOP-{sym}"
        whole_qty = int(math.floor(shares + 1e-6))
        return existing_order_id or f"MANUAL-GTC-STOP-{sym}-{whole_qty}"

    def cancel_order(self, order_id: str) -> bool:
        _ = order_id
        return True

    def get_broker_status(self) -> Dict[str, Any]:
        return {
            "broker_provider": "manual_zinvest",
            "connected": True,
            "trd_env": self.trd_env_name,
            "account_mode": self.account_mode,
            "token_expires_in_hours": None,
            "account_summary": {},
        }


def build_next_open_action_sheet(
    daemon: "TradingDaemon",
    now_utc: Optional[datetime] = None,
    tier_key: Optional[str] = None,
    notify: bool = False,
) -> Dict[str, Any]:
    """
    `UTC+8`-Friendly Completed-`1d` -> `T+1` Open Action Sheet Generator:
      - Enforces strict causality (`G1`): admits `session_day`'s `1d` bar ONLY if `now_et` is strictly
        past `session_close_time(session_day)` (or `session_day < now_et.date()`), so running during US RTH
        uses `<= T-1` completed `1d` bars and NEVER leaks future `16:00 ET` closes!
      - Produces exact `BUY`, `SELL / SCALE_OUT`, and `MODIFY_GTC_STOP` tickets for manual Zinvest execution
        before `09:30 ET` (`21:30 / 22:30 Beijing Time`).
    """
    ref_now = now_utc or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    now_et = ref_now.astimezone(ET_TZ)
    now_cn = ref_now.astimezone(CN_TZ)

    t_key = tier_key or daemon.settings.active_tier_key
    tier = daemon.settings.tiers_cfg.get_active(t_key)
    pipe = daemon.swing_pipeline

    pool_syms = [u.symbol for u in daemon._select_quota_safe_universe()]
    open_positions = daemon.store.get_positions()
    all_target = list(dict.fromkeys([*pool_syms, *open_positions.keys()]))
    daily_bars_map = pipe._fetch_260d_universe(all_target)

    # Determine latest strictly completed US daily session date (`< today` if market has not closed yet or weekend/holiday)
    close_t = session_close_time(now_et.date())
    market_already_closed_today = (
        is_trading_day(now_et.date())
        and (now_et.hour, now_et.minute) >= (close_t.hour, close_t.minute)
    )
    fallback_completed_d = now_et.date() if market_already_closed_today else add_trading_days(now_et.date(), -1)
    qqq_bars = daily_bars_map.get("QQQ", [])
    completed_dates = [
        daily_bar_session_date(b.timestamp)
        for b in qqq_bars
        if (daily_bar_session_date(b.timestamp) <= now_et.date() if market_already_closed_today else daily_bar_session_date(b.timestamp) < now_et.date())
    ]
    completed_as_of: date = completed_dates[-1] if completed_dates else fallback_completed_d
    next_open_exec_d: date = add_trading_days(completed_as_of, 1)

    def _causal_completed(bars: List[Any]) -> List[Any]:
        return [b for b in bars if daily_bar_session_date(b.timestamp) <= completed_as_of]

    def _earn_countdown_td(sym_k: str, earn_map: Dict[str, Any]) -> Optional[int]:
        ev = earn_map.get(sym_k)
        if ev is not None and ev.report_date >= completed_as_of:
            return count_trading_days_between(completed_as_of, ev.report_date)
        return None

    sliced_map = {s: _causal_completed(blist) for s, blist in daily_bars_map.items()}
    earn_events = daemon.earnings_feed.get_upcoming_events(
        symbols=all_target, ref_day=completed_as_of, allow_network=(daemon.bar_cache is not None)
    )

    regime = pipe.swing_engine.regime_detector.evaluate_daily(
        qqq_daily=sliced_map.get("QQQ", []),
        spy_daily=sliced_map.get("SPY", []),
        universe_daily=sliced_map,
        as_of_date=completed_as_of,
        include_completed_as_of=True,
    )

    sell_tickets: List[Dict[str, Any]] = []
    stop_ratchet_tickets: List[Dict[str, Any]] = []
    for sym, pos in open_positions.items():
        c_bars = sliced_map.get(sym, [])
        if not c_bars:
            continue
        pos_entry_utc = (
            pos.entry_time.replace(tzinfo=timezone.utc)
            if pos.entry_time.tzinfo is None
            else pos.entry_time.astimezone(timezone.utc)
        )
        if pos_entry_utc.astimezone(ET_TZ).date() > completed_as_of:
            continue
        atr_1d = compute_wilder_atr_series(c_bars, 14)[-1]
        # Work on a detached copy so generating a read-only action sheet never mutates SQLite!
        pos_copy = OpenPosition(
            symbol=pos.symbol,
            sector=pos.sector,
            shares=pos.shares,
            initial_shares=pos.initial_shares,
            entry_price=pos.entry_price,
            entry_time=pos_entry_utc,
            initial_stop=pos.initial_stop,
            current_stop=pos.current_stop,
            highest_price=pos.highest_price,
            risk_per_share=pos.risk_per_share,
            bars_held_15m=pos.bars_held_15m,
            days_held=pos.days_held,
            entry_atr_1d=pos.entry_atr_1d,
            stop_order_type=pos.stop_order_type,
            earnings_cushion_applied_date=pos.earnings_cushion_applied_date,
            breakeven_armed=pos.breakeven_armed,
            scaled_out=pos.scaled_out,
            broker_stop_order_id=pos.broker_stop_order_id,
            setup=pos.setup,
            metadata=dict(pos.metadata),
        )
        prev_stop = pos_copy.current_stop
        is_new_day = pos.metadata.get("last_swing_date") != completed_as_of.isoformat()
        curr_r = round((c_bars[-1].close - pos.entry_price) / max(0.01, pos.risk_per_share), 2)
        earn_td = _earn_countdown_td(sym, earn_events)
        act = daemon.exit_engine.step_daily_position(
            pos=pos_copy,
            daily_bar=c_bars[-1],
            atr_1d=atr_1d,
            tier=tier,
            upcoming_earnings=earn_events.get(sym),
            is_new_day=is_new_day,
        )
        if act.should_exit and act.shares_to_sell > 0:
            rem_sh = round(max(0.0, pos.shares - act.shares_to_sell), 4)
            sell_tickets.append(
                {
                    "action": "SELL_PARTIAL" if rem_sh > 1e-5 else "SELL_ALL",
                    "symbol": sym,
                    "shares_to_sell": act.shares_to_sell,
                    "remaining_shares": rem_sh,
                    "ref_close_price": round(c_bars[-1].close, 2),
                    "r_multiple": curr_r,
                    "earnings_countdown_td": earn_td,
                    "new_gtc_stop_for_remaining": round(pos_copy.current_stop, 2) if rem_sh >= 1.0 else None,
                    "earnings_cushion_date": pos_copy.earnings_cushion_applied_date,
                    "reason": act.reason.value if act.reason else "EXIT",
                    "note": act.note,
                }
            )
        elif pos_copy.current_stop > prev_stop + 0.005:
            stop_ratchet_tickets.append(
                {
                    "action": "MODIFY_GTC_STOP",
                    "symbol": sym,
                    "shares": int(math.floor(pos.shares)),
                    "old_stop": round(prev_stop, 2),
                    "new_stop": round(pos_copy.current_stop, 2),
                    "last_close": round(c_bars[-1].close, 2),
                    "r_multiple": curr_r,
                    "earnings_countdown_td": earn_td,
                }
            )

    # Build synthetic quotes from completed `1d` bars for deterministic ranking
    from zy_quant.models import QuoteSnapshot

    quotes = {}
    for s, blist in sliced_map.items():
        if blist:
            last_b = blist[-1]
            avg_dv = sum(x.close * x.volume for x in blist[-20:]) / max(1, min(20, len(blist)))
            quotes[s] = QuoteSnapshot(
                symbol=s,
                last_price=last_b.close,
                bid=round(last_b.close * 0.9997, 2),
                ask=round(last_b.close * 1.0003, 2),
                avg_daily_dollar_vol=avg_dv,
                timestamp=last_b.timestamp,
            )

    scored = pipe.swing_scorer.rank_swing_universe(
        quotes=quotes,
        daily_bars_map=sliced_map,
        qqq_daily_bars=sliced_map.get("QQQ", []),
        regime_light=regime.light,
        as_of_date=completed_as_of,
        earnings_events=earn_events,
        include_completed_as_of=True,
    )
    top_candidates = pipe.swing_scorer.select_active_top_n(
        [c if isinstance(c, dict) else c.__dict__ for c in scored]
    )

    v_cash = daemon.store.get_virtual_cash(t_key, tier.reference_equity_usd)
    mkt_val = sum(
        p.shares * float((sliced_map.get(p.symbol) or [p])[-1].close if sliced_map.get(p.symbol) else p.entry_price)  # type: ignore[attr-defined]
        for p in open_positions.values()
    )
    equity = v_cash + mkt_val
    avail_cash = v_cash
    acct_mode = str(getattr(daemon.gateway, "account_mode", "") or daemon.settings.effective_account_mode).upper()
    sim_raw_settled: Optional[float] = (
        daemon.store.get_settled_virtual_cash(t_key, tier.reference_equity_usd, next_open_exec_d.isoformat())
        if acct_mode == "CASH"
        else None
    )
    pos_scale = 1.0 if regime.light == RegimeLight.GREEN else daemon.settings.strategy_cfg.regime.yellow_position_scale

    buy_tickets: List[Dict[str, Any]] = []
    sim_open_positions: Dict[str, OpenPosition] = dict(open_positions)
    # Pure read-only risk checks for `GET /api/action-sheet`: NEVER mutate SQLite (`set_halted` / `stoploss_guard_state`)!
    halt_state = daemon.store.get_halt_state()
    next_open_ref_utc = datetime(next_open_exec_d.year, next_open_exec_d.month, next_open_exec_d.day, 14, 30, tzinfo=timezone.utc)
    sl_ok, _, _ = daemon.risk_gate.evaluate_stoploss_guard(next_open_ref_utc, persist=False)
    week_start_iso = (next_open_ref_utc - timedelta(days=7)).isoformat()
    base_buys_7d = daemon.store.count_trade_budget_orders_since(week_start_iso, side=OrderSide.BUY)
    pdt_5d = (
        daemon.risk_gate.count_rolling_5td_day_trades(next_open_ref_utc)
        if acct_mode == "MARGIN" and equity < 25_000.0
        else 0
    )
    sim_buys_next_open = 0
    # Advance `as_of_date` by +1 trading day so `compute_max_pairwise_correlation` (`< as_of_date`) includes `completed_as_of`!
    corr_ref_d = add_trading_days(completed_as_of, 1)
    if regime.light != RegimeLight.RED and not halt_state.get("halted") and sl_ok:
        for item in top_candidates:
            sym = str(item["symbol"]).upper()
            if sym in sim_open_positions:
                continue
            sig = pipe.swing_engine.evaluate_entry(
                symbol=sym,
                sector=str(item["sector"]),
                regime_light=regime.light,
                watchlist_score=float(item["total_score"]),
                stock_daily_bars=sliced_map.get(sym, []),
                qqq_daily_bars=sliced_map.get("QQQ", []),
                as_of_date=completed_as_of,
                recent_earnings=earn_events.get(sym),
                include_completed_as_of=True,
            )
            if sig is None:
                continue
            sizing_cash = (
                min(avail_cash, sim_raw_settled)
                if sim_raw_settled is not None
                else avail_cash
            )
            plan, st = daemon.exit_engine.build_swing_position_plan(
                signal=sig,
                account_equity_usd=equity,
                available_cash_usd=max(0.0, sizing_cash),
                tier=tier,
                position_scale=pos_scale,
            )
            if plan is None or st != "APPROVED":
                continue
            gate = evaluate_pure_portfolio_risk(
                plan=plan,
                tier=tier,
                account_equity_usd=equity,
                open_positions=sim_open_positions,
                daily_pnl_usd=0.0,
                buys_today=sim_buys_next_open,
                buys_7d=base_buys_7d + sim_buys_next_open,
                raw_settled_cash_usd=sim_raw_settled,
                account_mode=acct_mode,
                rolling_5d_day_trades=pdt_5d,
                daily_bars_map=sliced_map,
                as_of_date=corr_ref_d,
                enforce_swing_heat=True,
                corr_lookback_days=daemon.settings.strategy_cfg.swing.correlation_lookback_days,
            )
            if not gate.allowed:
                continue
            sim_buys_next_open += 1
            est_fee = daemon.fee_model.estimate_leg(plan.shares, plan.entry_price, OrderSide.BUY).total_friction_usd
            buy_tickets.append(
                {
                    "action": "BUY_NEXT_OPEN",
                    "symbol": sym,
                    "sector": plan.sector,
                    "setup": plan.setup.value,
                    "shares": int(math.floor(plan.shares)) if abs(plan.shares - round(plan.shares)) < 1e-6 else plan.shares,
                    "ref_close_price": round(plan.entry_price, 2),
                    "max_limit_price": round(plan.limit_price, 2),
                    "gtc_stop_price": round(plan.initial_stop, 2),
                    "notional_usd": round(plan.notional_usd, 2),
                    "risk_usd": round(plan.total_risk_usd, 2),
                    "r_multiple": round(plan.expected_reward_r, 2),
                    "expectancy_r": round(plan.expectancy_r, 2),
                    "earnings_countdown_td": _earn_countdown_td(sym, earn_events),
                }
            )
            sim_open_positions[sym] = OpenPosition(
                symbol=sym,
                sector=plan.sector,
                shares=plan.shares,
                initial_shares=plan.shares,
                entry_price=plan.entry_price,
                entry_time=ref_now,
                initial_stop=plan.initial_stop,
                current_stop=plan.initial_stop,
                highest_price=plan.entry_price,
                risk_per_share=plan.risk_per_share,
                setup=plan.setup.value,
                metadata={"last_mark_price": plan.entry_price},
            )
            avail_cash -= plan.notional_usd + est_fee
            if sim_raw_settled is not None:
                sim_raw_settled = max(0.0, sim_raw_settled - (plan.shares * plan.limit_price + est_fee))

    sheet = {
        "completed_session_date_et": completed_as_of.isoformat(),
        "next_open_execution_date_et": next_open_exec_d.isoformat(),
        "generated_at_beijing": now_cn.strftime("%Y-%m-%d %H:%M:%S CST"),
        "tier_key": t_key,
        "equity_usd": round(equity, 2),
        "cash_usd": round(v_cash, 2),
        "regime": regime.light.value,
        "regime_reason": regime.reason,
        "breadth_above_sma50_pct": regime.breadth_above_sma50_pct,
        "sell_tickets": sell_tickets,
        "stop_ratchet_tickets": stop_ratchet_tickets,
        "buy_tickets": buy_tickets,
    }
    if notify:
        lines = [f"[{completed_as_of.isoformat()} -> {next_open_exec_d.isoformat()}] Regime={regime.light.value}"]
        for st_t in sell_tickets:
            lines.append(
                f"SELL {st_t['symbol']} x{st_t['shares_to_sell']} @ ~${st_t['ref_close_price']:.2f} "
                f"({st_t['r_multiple']:+.2f}R, {st_t['reason']})"
            )
        for rt_t in stop_ratchet_tickets:
            lines.append(
                f"RATCHET STOP {rt_t['symbol']} x{rt_t['shares']}: ${rt_t['old_stop']:.2f} -> ${rt_t['new_stop']:.2f} "
                f"({rt_t['r_multiple']:+.2f}R)"
            )
        for bt_t in buy_tickets:
            lines.append(
                f"BUY {bt_t['symbol']} x{bt_t['shares']} <= ${bt_t['max_limit_price']:.2f}, "
                f"GTC Stop=${bt_t['gtc_stop_price']:.2f} (+{bt_t['expectancy_r']:.2f}R)"
            )
        daemon.notifier.send("Next-Open Swing Action Sheet", "\n".join(lines))
    return sheet


def record_manual_execution_fill(
    daemon: "TradingDaemon",
    symbol: str,
    side: OrderSide,
    shares: float,
    fill_price: float,
    stop_price: Optional[float] = None,
    sector: Optional[str] = None,
    setup: str = "MANUAL_SWING",
    exit_reason: str = "MANUAL_EXIT",
    earnings_cushion_date: Optional[str] = None,
    fee_usd: Optional[float] = None,
    tier_key: Optional[str] = None,
    now_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """
    Records a confirmed manual broker execution (e.g., Zinvest Global `尊嘉金融`) directly into SQLite
    (`orders`, `positions`, `closed_trades`, and stateful `virtual_cash`) under `_order_lock`.
    """
    if shares <= 0 or fill_price <= 0:
        raise ValueError("Manual fill `shares` and `fill_price` must both be > 0.")

    ref_now = now_utc or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    sym = symbol.strip().upper()
    uni_sector_map = {u.symbol.upper(): u.sector for u in daemon.settings.watchlist_cfg.universe}
    resolved_sector = (
        sector.strip()
        if (sector and sector.strip() and sector.strip() != "Technology")
        else uni_sector_map.get(sym, sector.strip() if (sector and sector.strip()) else "Technology")
    )
    t_key = tier_key or daemon.settings.active_tier_key
    t_prof = daemon.settings.tiers_cfg.get_active(t_key)

    fm = daemon.fee_model if isinstance(daemon.fee_model, ZinvestUSFeeModel) else ZinvestUSFeeModel()
    eff_fee = round(
        float(fee_usd)
        if fee_usd is not None
        else fm.estimate_leg(shares, fill_price, side, slippage_bps=0.0).hard_fee_usd,
        4,
    )
    cid = f"MAN-{side.value}-{sym}-{ref_now.strftime('%Y%m%d%H%M%S%f')[:17]}"

    with daemon._order_lock:
        # Ensure virtual_cash ledger is initialized for both SIMULATE and manual REAL tracking
        daemon.store.get_virtual_cash(t_key, t_prof.reference_equity_usd)
        open_positions = daemon.store.get_positions()

        if side == OrderSide.BUY:
            init_stop = round(stop_price if (stop_price and stop_price > 0) else fill_price * 0.94, 2)
            if init_stop >= fill_price:
                raise ValueError(f"Protective stop_price (${init_stop:.2f}) must be strictly below fill_price (${fill_price:.2f}).")
            rps = max(0.01, round(fill_price - init_stop, 4))
            meta = {
                "symbol": sym,
                "sector": resolved_sector,
                "initial_stop": init_stop,
                "risk_per_share": rps,
                "setup": setup,
                "tier_key": t_key,
            }
            daemon.store.record_order_intent(cid, sym, OrderSide.BUY, shares, fill_price, "Manual Zinvest BUY fill", plan_meta=meta, created_at=ref_now)
            daemon.store.update_order_status(
                cid,
                OrderStatus.FILLED,
                broker_order_id=cid,
                fill_price=fill_price,
                avg_fill_price=fill_price,
                fee_usd=eff_fee,
                filled_shares=shares,
                reconciled_shares=shares,
            )
            existing = open_positions.get(sym)
            if existing is None:
                pos = OpenPosition(
                    symbol=sym,
                    sector=resolved_sector,
                    shares=shares,
                    initial_shares=shares,
                    entry_price=fill_price,
                    entry_time=ref_now,
                    initial_stop=init_stop,
                    current_stop=init_stop,
                    highest_price=fill_price,
                    risk_per_share=rps,
                    stop_order_type="CLIENT_FRAC_RTH" if shares < 1.0 else "GTC_STOP",
                    broker_stop_order_id=f"MANUAL-GTC-STOP-{sym}-{int(math.floor(shares))}" if shares >= 1.0 else f"SIM-CLIENT-FRAC-STOP-{sym}",
                    setup=setup,
                    metadata={"buy_fee_usd": eff_fee, "last_mark_price": fill_price, "tier_key": t_key},
                )
            else:
                rem_unamortized_fee = float(existing.metadata.get("buy_fee_usd") or 0.0) * (
                    existing.shares / max(1e-6, existing.initial_shares)
                )
                tot_sh = round(existing.shares + shares, 6)
                w_avg = round((existing.shares * existing.entry_price + shares * fill_price) / tot_sh, 4)
                existing.shares = tot_sh
                existing.initial_shares = tot_sh
                existing.entry_price = w_avg
                existing.current_stop = max(existing.current_stop, init_stop)
                existing.highest_price = max(existing.highest_price, fill_price)
                existing.risk_per_share = max(0.01, round(existing.entry_price - existing.initial_stop, 4))
                existing.stop_order_type = "CLIENT_FRAC_RTH" if tot_sh < 1.0 else "GTC_STOP"
                existing.broker_stop_order_id = (
                    f"MANUAL-GTC-STOP-{sym}-{int(math.floor(tot_sh))}"
                    if tot_sh >= 1.0
                    else f"SIM-CLIENT-FRAC-STOP-{sym}"
                )
                existing.metadata["buy_fee_usd"] = round(rem_unamortized_fee + eff_fee, 4)
                existing.metadata["last_mark_price"] = fill_price
                pos = existing
            daemon.store.upsert_position(pos)
            daemon.store.adjust_virtual_cash(t_key, -(shares * fill_price + eff_fee), t_prof.reference_equity_usd)
            return {
                "status": "RECORDED_BUY",
                "client_order_id": cid,
                "symbol": sym,
                "shares": pos.shares,
                "entry_price": pos.entry_price,
                "current_stop": pos.current_stop,
                "fee_usd": eff_fee,
                "cash_usd": round(daemon.store.get_virtual_cash(t_key, t_prof.reference_equity_usd), 2),
            }

        # OrderSide.SELL
        pos = open_positions.get(sym)
        if pos is None or pos.shares < shares - 1e-5:
            held = 0.0 if pos is None else pos.shares
            raise ValueError(f"Cannot record manual SELL of {shares} sh for {sym}: only {held} sh open in ledger.")
        alloc_buy_fee = float(pos.metadata.get("buy_fee_usd") or 0.0) * (shares / max(1e-6, pos.initial_shares))
        daemon.store.record_order_intent(cid, sym, OrderSide.SELL, shares, fill_price, f"Manual Zinvest SELL ({exit_reason})", created_at=ref_now)
        daemon.store.update_order_status(
            cid,
            OrderStatus.FILLED,
            broker_order_id=cid,
            fill_price=fill_price,
            avg_fill_price=fill_price,
            fee_usd=eff_fee,
            filled_shares=shares,
            reconciled_shares=shares,
        )
        daemon.store.record_closed_trade(
            symbol=sym,
            setup=pos.setup,
            shares=shares,
            entry_price=pos.entry_price,
            exit_price=fill_price,
            fee_usd=round(alloc_buy_fee + eff_fee, 4),
            risk_per_share=pos.risk_per_share,
            exit_reason=exit_reason,
            entry_time=pos.entry_time.isoformat(),
            exit_time=ref_now.isoformat(),
        )
        pos.shares = round(pos.shares - shares, 6)
        if stop_price and stop_price > pos.current_stop:
            pos.current_stop = round(stop_price, 2)
        if pos.shares <= 1e-5:
            daemon.store.remove_position(sym)
        else:
            pos.scaled_out = True
            pos.breakeven_armed = True
            if earnings_cushion_date:
                pos.earnings_cushion_applied_date = str(earnings_cushion_date)
            elif exit_reason == "PRE_EARNINGS_CUSHION":
                ev_map = daemon.earnings_feed.get_upcoming_events(
                    symbols=[sym], ref_day=ref_now.astimezone(ET_TZ).date(), allow_network=False
                )
                if ev_map.get(sym):
                    pos.earnings_cushion_applied_date = ev_map[sym].report_date.isoformat()
                else:
                    pos.earnings_cushion_applied_date = ref_now.astimezone(ET_TZ).date().isoformat()
            pos.broker_stop_order_id = (
                f"MANUAL-GTC-STOP-{sym}-{int(math.floor(pos.shares))}"
                if pos.shares >= 1.0
                else f"SIM-CLIENT-FRAC-STOP-{sym}"
            )
            daemon.store.upsert_position(pos)
        daemon.store.adjust_virtual_cash(
            t_key,
            shares * fill_price - eff_fee,
            t_prof.reference_equity_usd,
            trade_date_et_iso=ref_now.astimezone(ET_TZ).date().isoformat(),
        )
        return {
            "status": "RECORDED_SELL",
            "client_order_id": cid,
            "symbol": sym,
            "sold_shares": shares,
            "remaining_shares": max(0.0, pos.shares),
            "fill_price": fill_price,
            "fee_usd": eff_fee,
            "cash_usd": round(daemon.store.get_virtual_cash(t_key, t_prof.reference_equity_usd), 2),
        }
