from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, Optional, Sequence

from zy_quant.config import DaemonConfig, TierProfile
from zy_quant.intel.market_hours import (
    ET_TZ,
    add_trading_days,
    count_trading_days_between,
)
from zy_quant.models import Bar, OpenPosition, OrderSide, PositionPlan
from zy_quant.risk.correlation import compute_max_pairwise_correlation

if TYPE_CHECKING:
    from zy_quant.storage.state_store import StateStore


@dataclass
class RiskDecision:
    allowed: bool
    reason: str


@dataclass(frozen=True)
class PortfolioHeatSnapshot:
    principal_heat_usd: float
    principal_heat_pct: float
    open_drawdown_heat_usd: float
    open_drawdown_heat_pct: float
    in_flight_risk_usd: float


TREASURY_SWEEP_SYMBOLS = frozenset({"SGOV", "BIL"})


def is_treasury_sweep_symbol(symbol: str, configured_sweep_symbol: str = "SGOV") -> bool:
    """Returns True if `symbol` is a short-term US Treasury cash-sweep ETF (`SGOV` / `BIL` / configured symbol)."""
    sym_u = (symbol or "").strip().upper()
    cfg_u = (configured_sweep_symbol or "SGOV").strip().upper()
    return bool(sym_u) and (sym_u in TREASURY_SWEEP_SYMBOLS or sym_u == cfg_u)


def is_treasury_sweep_position(pos: OpenPosition, configured_sweep_symbol: str = "SGOV") -> bool:
    """Returns True if `pos` is a parked Treasury cash-sweep position (`SGOV`/`BIL` or `TREASURY_SWEEP`)."""
    return (
        is_treasury_sweep_symbol(pos.symbol, configured_sweep_symbol)
        or pos.setup == "TREASURY_SWEEP"
        or pos.stop_order_type == "TREASURY_SWEEP"
        or str(pos.broker_stop_order_id or "") == "SWEEP-NO-STOP"
    )


def _is_sweep_order_row(row: Mapping[str, Any], configured_sweep_symbol: str = "SGOV") -> bool:
    sym = str(row.get("symbol") or "").strip().upper()
    cid = str(row.get("client_order_id") or "").strip().upper()
    if is_treasury_sweep_symbol(sym, configured_sweep_symbol) or cid.startswith("SWEEP-"):
        return True
    try:
        p_meta = json.loads(row.get("plan_json") or "{}")
    except (TypeError, ValueError):
        p_meta = {}
    return str(p_meta.get("setup") or "").upper() == "TREASURY_SWEEP"


def resolve_single_asset_cap_pct(tier: TierProfile, sector: str) -> float:
    """
    Single source of truth for per-position notional concentration cap across
    Sizing, Live Risk Gate, and Backtest Engine:
      - Multi-slot / swing-governed tiers (`enforce_swing_caps` or `>= 3` slots):
        `<= 25%` single equity (`max_single_equity_pct`) or `<= 35%` `Sector_ETF` (`max_sector_etf_pct`).
      - Single-slot smoke-test tier (`tier_1k`): uses `tier.max_position_pct`.
    """
    is_etf = sector.endswith("_ETF")
    if tier.enforce_swing_caps or tier.max_concurrent_positions >= 3:
        return min(
            tier.max_position_pct,
            tier.max_sector_etf_pct if is_etf else tier.max_single_equity_pct,
        )
    return tier.max_position_pct


def compute_portfolio_heat(
    open_positions: Dict[str, OpenPosition],
    active_buys: Sequence[Dict[str, Any]],
    account_equity_usd: float,
    sweep_symbol: str = "SGOV",
) -> PortfolioHeatSnapshot:
    """
    Computes dual Portfolio Heat metrics:
      1. Principal Heat: `sum(max(0, entry_price - current_stop) * shares)` + in-flight BUY risk.
         Once a winning position ratchets `current_stop >= entry_price` (breakeven armed),
         its Principal Heat drops to $0.00 (0%), freeing risk budget for new trend leaders!
      2. Open-Equity Drawdown Heat: `sum(max(0, mark_price - current_stop) * shares)` + in-flight risk.
      * Treasury cash-sweep positions (`SGOV` / `BIL`) carry 0R equity stop risk and are excluded.
    """
    eq = max(1.0, account_equity_usd)
    principal_usd = 0.0
    drawdown_usd = 0.0

    for p in open_positions.values():
        if is_treasury_sweep_position(p, sweep_symbol):
            continue
        principal_usd += max(0.0, (p.entry_price - p.current_stop) * p.shares)
        mark_px = float(p.metadata.get("last_mark_price") or p.highest_price or p.entry_price)
        drawdown_usd += max(0.0, (mark_px - p.current_stop) * p.shares)

    in_flight_risk = 0.0
    for o in active_buys:
        if _is_sweep_order_row(o, sweep_symbol):
            continue
        rem_sh = max(0.0, float(o.get("shares") or 0.0) - float(o.get("filled_shares") or 0.0))
        if rem_sh <= 0:
            continue
        try:
            p_meta = json.loads(o.get("plan_json") or "{}")
        except (TypeError, ValueError):
            p_meta = {}
        rps = float(p_meta.get("risk_per_share") or 0.0)
        if rps <= 0:
            init_stop = float(p_meta.get("initial_stop") or 0.0)
            lim_px = float(o.get("limit_price") or 0.0)
            rps = max(0.0, lim_px - init_stop) if init_stop > 0 else lim_px * 0.03
        in_flight_risk += rem_sh * rps

    tot_principal = principal_usd + in_flight_risk
    tot_drawdown = drawdown_usd + in_flight_risk
    return PortfolioHeatSnapshot(
        principal_heat_usd=round(tot_principal, 2),
        principal_heat_pct=round((tot_principal / eq) * 100.0, 2),
        open_drawdown_heat_usd=round(tot_drawdown, 2),
        open_drawdown_heat_pct=round((tot_drawdown / eq) * 100.0, 2),
        in_flight_risk_usd=round(in_flight_risk, 2),
    )


def evaluate_pure_portfolio_risk(
    plan: PositionPlan,
    tier: TierProfile,
    account_equity_usd: float,
    open_positions: Dict[str, OpenPosition],
    active_buys: Sequence[Dict[str, Any]] = (),
    extra_pending_symbols: Optional[Iterable[str]] = None,
    daily_pnl_usd: float = 0.0,
    buys_today: int = 0,
    buys_7d: int = 0,
    raw_settled_cash_usd: Optional[float] = None,
    account_mode: str = "CASH",
    rolling_5d_day_trades: int = 0,
    daily_bars_map: Optional[Mapping[str, Sequence[Bar]]] = None,
    as_of_date: Optional[date] = None,
    enforce_swing_heat: bool = False,
    corr_lookback_days: int = 60,
    sweep_symbol: str = "SGOV",
) -> RiskDecision:
    """
    Stateless, zero-I/O portfolio risk kernel shared identically by `MandateRiskGate` (live/paper)
    and `BacktestEngine` (`1d` & `hybrid_1545`), eliminating duplicate hand-copied risk math.
    `raw_settled_cash_usd` (when passed for Cash accounts) must be unreserved settled cash BEFORE
    subtracting open `active_buys`, since Step 3 sums `active_buys` limit reservations directly.
    """
    eq = max(1.0, account_equity_usd)

    # 1. Daily Realized Loss Circuit Breaker
    if tier.max_daily_loss_pct > 0:
        max_loss_usd = -abs(eq * tier.max_daily_loss_pct)
        if daily_pnl_usd <= max_loss_usd:
            return RiskDecision(
                False,
                f"Daily loss circuit breaker active (${daily_pnl_usd:.2f} <= ${max_loss_usd:.2f})",
            )

    # 2. Daily & Weekly Trade Frequency Caps + Margin <$25k FINRA PDT Guard
    if buys_today >= tier.max_trades_per_day:
        return RiskDecision(
            False,
            f"Daily trade frequency cap reached ({buys_today}/{tier.max_trades_per_day})",
        )
    if buys_7d >= tier.max_trades_per_week:
        return RiskDecision(
            False,
            f"Weekly trade frequency cap reached ({buys_7d}/{tier.max_trades_per_week}) to preserve fee budget",
        )
    if (account_mode or "CASH").strip().upper() == "MARGIN" and eq < 25_000.0 and rolling_5d_day_trades >= 3:
        return RiskDecision(
            False,
            f"FINRA PDT guard (<$25k MARGIN): {rolling_5d_day_trades}/3 day trades used in rolling 5 trading days",
        )

    # 3. Cash-Account T+1 Settled-Cash GFV Guard (includes limit cushion, est entry fee & open BUY reservations)
    if raw_settled_cash_usd is not None:
        in_flight_buy_notional = sum(
            max(0.0, float(o.get("shares") or 0.0) - float(o.get("filled_shares") or 0.0))
            * float(o.get("limit_price") or 0.0)
            for o in active_buys
        )
        plan_entry_cost = (
            plan.shares * plan.limit_price + 0.5 * max(0.0, plan.estimated_round_trip_fee_usd)
        )
        required_settled_usd = plan_entry_cost + in_flight_buy_notional
        if required_settled_usd > raw_settled_cash_usd + 1e-6:
            return RiskDecision(
                False,
                f"Unsettled cash GFV guard: required ${required_settled_usd:.2f} > settled cash ${raw_settled_cash_usd:.2f}",
            )

    # 4. Position Slot & Duplicate Symbol Check (excluding Treasury cash-sweep positions/orders)
    open_upper = {
        s.upper()
        for s, p in open_positions.items()
        if not is_treasury_sweep_position(p, sweep_symbol)
    }
    pending_buy_symbols = {
        str(o["symbol"]).upper()
        for o in active_buys
        if o.get("symbol") and not _is_sweep_order_row(o, sweep_symbol)
    }
    if extra_pending_symbols:
        pending_buy_symbols |= {
            s.upper()
            for s in extra_pending_symbols
            if not is_treasury_sweep_symbol(s, sweep_symbol)
        }

    sym_u = plan.symbol.upper()
    if sym_u in open_upper:
        return RiskDecision(False, f"Position already open in {plan.symbol}")
    if sym_u in pending_buy_symbols:
        return RiskDecision(
            False, f"In-flight BUY order already pending/submitted in {plan.symbol}"
        )

    occupied_symbols = open_upper | pending_buy_symbols
    if len(occupied_symbols) >= tier.max_concurrent_positions:
        return RiskDecision(
            False,
            f"Max concurrent slots reached ({len(occupied_symbols)}/{tier.max_concurrent_positions} including in-flight orders)",
        )

    # 5. Single-Asset Cap & Dual Portfolio Heat Gates
    if enforce_swing_heat or tier.enforce_swing_caps:
        single_cap = resolve_single_asset_cap_pct(tier, plan.sector)
        if (plan.notional_usd / eq) > single_cap + 1e-6:
            return RiskDecision(
                False,
                f"Single-asset cap exceeded for {plan.symbol} ({plan.notional_usd/eq*100:.1f}% > {single_cap*100:.0f}%)",
            )

        heat = compute_portfolio_heat(open_positions, active_buys, eq, sweep_symbol=sweep_symbol)
        proj_principal_pct = (heat.principal_heat_usd + plan.total_risk_usd) / eq
        if proj_principal_pct > tier.max_portfolio_heat_pct + 1e-6:
            return RiskDecision(
                False,
                f"Portfolio Principal Heat cap exceeded ({proj_principal_pct*100:.2f}% > {tier.max_portfolio_heat_pct*100:.1f}%)",
            )
        proj_dd_pct = (heat.open_drawdown_heat_usd + plan.total_risk_usd) / eq
        if proj_dd_pct > tier.max_drawdown_heat_pct + 1e-6:
            return RiskDecision(
                False,
                f"Portfolio Open-Equity Heat cap exceeded ({proj_dd_pct*100:.2f}% > {tier.max_drawdown_heat_pct*100:.1f}%)",
            )

    # 6. GICS Sector Concentration Cap (excluding Treasury cash-sweep positions)
    sector_notional = sum(
        p.shares * p.entry_price
        for p in open_positions.values()
        if p.sector == plan.sector and not is_treasury_sweep_position(p, sweep_symbol)
    )
    for o in active_buys:
        if _is_sweep_order_row(o, sweep_symbol):
            continue
        try:
            p_meta = json.loads(o.get("plan_json") or "{}")
        except (TypeError, ValueError):
            p_meta = {}
        if p_meta.get("sector") == plan.sector:
            rem_sh = max(
                0.0, float(o.get("shares") or 0.0) - float(o.get("filled_shares") or 0.0)
            )
            sector_notional += rem_sh * float(o.get("limit_price") or 0.0)

    projected_sector_pct = (sector_notional + plan.notional_usd) / eq
    if projected_sector_pct > tier.max_sector_weight_pct + 1e-6:
        return RiskDecision(
            False,
            f"Sector '{plan.sector}' cap exceeded ({projected_sector_pct*100:.1f}% > {tier.max_sector_weight_pct*100:.0f}%)",
        )

    # 7. 60-Day Causal Pairwise Return Correlation Guard against `open | pending_buys`
    if daily_bars_map and occupied_symbols and as_of_date is not None:
        max_corr, peer_sym = compute_max_pairwise_correlation(
            candidate_symbol=plan.symbol,
            comparison_symbols=occupied_symbols,
            daily_bars_map=daily_bars_map,
            as_of_date=as_of_date,
            lookback_days=corr_lookback_days,
        )
        if max_corr is not None and max_corr > tier.max_pair_corr:
            return RiskDecision(
                False,
                f"60d correlation guard rejected {plan.symbol}: corr={max_corr:.2f} with {peer_sym} > {tier.max_pair_corr:.2f}",
            )

    return RiskDecision(True, "APPROVED")


class MandateRiskGate:
    """
    Isolated Fail-Closed Pre-Trade Risk Gate (inspired by HKUDS/Vibe-Trading & Freqtrade):
      1. Global Kill-Switch check (persisted in SQLite across restarts)
      2. Runaway Loop Breaker (if orders in last 60s >= max_orders_per_minute -> auto-latch HALT)
      3. Daily Realized Loss Circuit Breaker (-2.0% / tier max_daily_loss_pct, anchored to ET_TZ)
      4. `StoplossGuard` Whipsaw Cooldown (>= 3 distinct `(symbol, entry_time)` stops in 10 ET trading
         days after `cooldown_triggered_at` watermark -> 5 ET trading-day hard entry cooldown)
      5. Daily & Weekly Trade Frequency Caps + Duplicate / Slot Locks (including in-flight orders)
      6. Portfolio Heat Gate (Principal Heat & Open-Equity Drawdown Heat) + Single-Equity (<=25%)
         / Sector_ETF (<=35%) / Sector Concentration Caps
      7. 60-Day Pairwise Return Correlation Guard (`max_pair_corr <= 0.75` vs `open | pending_buys`)
    """

    def __init__(self, store: StateStore, daemon_cfg: DaemonConfig) -> None:
        self.store = store
        self.daemon_cfg = daemon_cfg

    def evaluate_stoploss_guard(
        self, ref_now: datetime, persist: bool = True
    ) -> tuple[bool, str, Dict[str, Any]]:
        cfg = self.daemon_cfg.stoploss_guard
        if not cfg.enabled:
            return True, "DISABLED", {"active": False}

        today_et = ref_now.astimezone(ET_TZ).date()
        state = self.store.get_flag("stoploss_guard_state") or {}
        cooldown_until_str = state.get("cooldown_until_date")
        watermark_iso = str(state.get("cooldown_triggered_at") or "")

        if cooldown_until_str:
            until_d = date.fromisoformat(str(cooldown_until_str))
            if today_et <= until_d:
                return (
                    False,
                    f"StoplossGuard cooldown active through {until_d.isoformat()} ET",
                    {
                        "active": True,
                        "cooldown_until_date": until_d.isoformat(),
                        "cooldown_triggered_at": watermark_iso,
                    },
                )

        # Query distinct `(symbol, entry_time)` INITIAL_ATR_STOP episodes strictly after watermark!
        episodes = self.store.list_stop_out_episodes_since(after_iso=watermark_iso)
        recent_eps: List[Dict[str, Any]] = []
        for ep in episodes:
            exit_dt = datetime.fromisoformat(str(ep["exit_time"]))
            if exit_dt.tzinfo is None:
                exit_dt = exit_dt.replace(tzinfo=timezone.utc)
            exit_d_et = exit_dt.astimezone(ET_TZ).date()
            if exit_d_et <= today_et and count_trading_days_between(exit_d_et, today_et) <= cfg.lookback_trading_days:
                recent_eps.append(ep)

        if len(recent_eps) >= cfg.max_stops_in_window:
            cooldown_until = add_trading_days(today_et, cfg.cooldown_trading_days)
            # Advance watermark past all consumed episodes so Day 6 never re-triggers on prior stops!
            new_watermark = max(str(ep["exit_time"]) for ep in recent_eps)
            new_state = {
                "active": True,
                "cooldown_until_date": cooldown_until.isoformat(),
                "cooldown_triggered_at": new_watermark,
                "triggered_episodes": len(recent_eps),
            }
            if persist:
                self.store.set_flag("stoploss_guard_state", new_state)
            return (
                False,
                f"StoplossGuard triggered ({len(recent_eps)} distinct stops in {cfg.lookback_trading_days}td) "
                f"-> hard cooldown through {cooldown_until.isoformat()} ET",
                new_state,
            )

        return (
            True,
            "OK",
            {
                "active": False,
                "recent_stop_episodes": len(recent_eps),
                "cooldown_triggered_at": watermark_iso,
            },
        )

    def count_rolling_5td_day_trades(self, ref_now: datetime) -> int:
        """
        Counts distinct `(symbol, entry_time)` round-trip day trades (`entry_date == exit_date` in `ET_TZ`)
        within the inclusive 5-trading-day FINRA PDT window `[add_trading_days(today_et, -4) .. today_et]`.
        """
        today_et = ref_now.astimezone(ET_TZ).date()
        win_start_d = add_trading_days(today_et, -4)
        since_utc = datetime.combine(win_start_d, time(0, 0), tzinfo=ET_TZ).astimezone(timezone.utc)
        episodes = self.store.list_closed_episodes_since(since_utc.isoformat())
        count = 0
        for ep in episodes:
            try:
                en_dt = datetime.fromisoformat(str(ep["entry_time"]))
                ex_dt = datetime.fromisoformat(str(ep["exit_time"]))
                if en_dt.tzinfo is None:
                    en_dt = en_dt.replace(tzinfo=timezone.utc)
                if ex_dt.tzinfo is None:
                    ex_dt = ex_dt.replace(tzinfo=timezone.utc)
                en_d = en_dt.astimezone(ET_TZ).date()
                ex_d = ex_dt.astimezone(ET_TZ).date()
                if en_d == ex_d and win_start_d <= ex_d <= today_et:
                    count += 1
            except Exception:
                continue
        return count

    def get_portfolio_heat_snapshot(
        self,
        open_positions: Dict[str, OpenPosition],
        account_equity_usd: float,
        sweep_symbol: str = "SGOV",
    ) -> PortfolioHeatSnapshot:
        active_buys = self.store.get_active_orders(side=OrderSide.BUY)
        return compute_portfolio_heat(
            open_positions, active_buys, account_equity_usd, sweep_symbol=sweep_symbol
        )

    def check_entry(
        self,
        plan: PositionPlan,
        tier: TierProfile,
        account_equity_usd: float,
        open_positions: Dict[str, OpenPosition],
        now: datetime | None = None,
        daily_bars_map: Optional[Mapping[str, Sequence[Bar]]] = None,
        as_of_date: Optional[date] = None,
        extra_pending_symbols: Optional[Iterable[str]] = None,
        enforce_swing_heat: bool = False,
        corr_lookback_days: int = 60,
        raw_settled_cash_usd: Optional[float] = None,
        account_mode: str = "CASH",
        sweep_symbol: str = "SGOV",
    ) -> RiskDecision:
        ref_now = now or datetime.now(timezone.utc)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=timezone.utc)

        # 1. Global Kill-Switch
        halt = self.store.get_halt_state()
        if halt.get("halted"):
            return RiskDecision(False, f"Global Kill-Switch HALTED: {halt.get('reason')}")

        # 2. Runaway Order Burst Circuit Breaker (1-minute window, excluding cash-sweep orders)
        one_min_ago = (ref_now - timedelta(seconds=60)).isoformat()
        recent_rows = self.store.query_orders(start_iso=one_min_ago, limit=100)
        recent_burst = sum(
            1
            for r in recent_rows
            if r.get("status") != "REJECTED" and not _is_sweep_order_row(r, sweep_symbol)
        )
        if recent_burst >= self.daemon_cfg.max_orders_per_minute:
            msg = f"Auto-HALT: {recent_burst} orders within 60s exceeded limit ({self.daemon_cfg.max_orders_per_minute})"
            self.store.set_halted(True, msg)
            return RiskDecision(False, msg)

        # 3. StoplossGuard Whipsaw Cooldown (distinct episodes + watermark)
        et_today = ref_now.astimezone(ET_TZ).date()
        sl_ok, sl_reason, _ = self.evaluate_stoploss_guard(ref_now)
        if not sl_ok:
            return RiskDecision(False, sl_reason)

        # 4. Delegate all mathematical portfolio checks to the single shared pure kernel!
        et_day_start_utc = datetime.combine(et_today, time(0, 0), tzinfo=ET_TZ).astimezone(timezone.utc)
        day_start = et_day_start_utc.isoformat()
        daily_pnl = self.store.realized_pnl_since(day_start)

        def _count_non_sweep_buys(since_iso: str) -> int:
            rows = self.store.query_orders(start_iso=since_iso, side="BUY", limit=500)
            return sum(
                1
                for r in rows
                if r.get("status") not in ("REJECTED", "FAILED")
                and not (
                    r.get("status") in ("CANCELLED", "EXPIRED")
                    and float(r.get("filled_shares") or 0.0) <= 0.0
                )
                and not _is_sweep_order_row(r, sweep_symbol)
            )

        buys_today = _count_non_sweep_buys(day_start)
        week_start = (ref_now - timedelta(days=7)).isoformat()
        buys_week = _count_non_sweep_buys(week_start)
        active_buys = self.store.get_active_orders(side=OrderSide.BUY)
        mode_norm = (account_mode or "CASH").strip().upper()
        day_trades_5d = (
            self.count_rolling_5td_day_trades(ref_now)
            if mode_norm == "MARGIN" and account_equity_usd < 25_000.0
            else 0
        )

        return evaluate_pure_portfolio_risk(
            plan=plan,
            tier=tier,
            account_equity_usd=account_equity_usd,
            open_positions=open_positions,
            active_buys=active_buys,
            extra_pending_symbols=extra_pending_symbols,
            daily_pnl_usd=daily_pnl,
            buys_today=buys_today,
            buys_7d=buys_week,
            raw_settled_cash_usd=raw_settled_cash_usd,
            account_mode=mode_norm,
            rolling_5d_day_trades=day_trades_5d,
            daily_bars_map=daily_bars_map,
            as_of_date=as_of_date or et_today,
            enforce_swing_heat=enforce_swing_heat,
            corr_lookback_days=corr_lookback_days,
            sweep_symbol=sweep_symbol,
        )
