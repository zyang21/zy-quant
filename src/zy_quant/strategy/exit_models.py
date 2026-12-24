from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from typing import Optional, Tuple

from zy_quant.config import ExitModelsConfig, TierProfile
from zy_quant.fees import FeeModelProtocol
from zy_quant.intel.market_hours import add_trading_days, daily_bar_session_date
from zy_quant.models import (
    Bar,
    EarningsEvent,
    EntrySignal,
    ExitReason,
    OpenPosition,
    PositionPlan,
)
from zy_quant.risk.mandate_gate import resolve_single_asset_cap_pct


@dataclass
class ExitAction:
    should_exit: bool
    shares_to_sell: float
    exit_price: float
    reason: Optional[ExitReason]
    updated_stop: float
    note: str = ""


class ScientificExitAndSizingEngine:
    """
    Step 4: Mathematical Daily Swing Position Sizing & Exit Engine (`swing_1d`):
      1. Wilder 1d ATR Initial Stop: S_init = P_entry - k_sl * ATR_1d (capped at swing_max_hard_stop_pct)
      2. BMO (T-1) / AMC (T-0) 3-Tier Pre-Earnings Profit-Cushion Rule
      3. Breakeven Lift (+1.5R) + 1d ATR Chandelier Trailing Exit with monotonic upward ratchet
      4. Multi-Week Daily Time Stop (time_stop_trading_days if unrealized < +0.25R)
      5. Positive Expectancy & Fixed-Fractional Sizing net of exact broker friction
    """

    def __init__(self, cfg: ExitModelsConfig, fee_model: FeeModelProtocol) -> None:
        self.cfg = cfg
        self.fee_model = fee_model

    def build_swing_position_plan(
        self,
        signal: EntrySignal,
        account_equity_usd: float,
        available_cash_usd: float,
        tier: TierProfile,
        position_scale: float = 1.0,
    ) -> Tuple[Optional[PositionPlan], str]:
        """
        Closed-Form Auditable Daily Swing Sizing (`swing_1d`):
          1. `1R` per share: `clamp(initial_atr_1d_multiplier * atr_1d, 2.5% px, swing_max_hard_stop_pct * px)`
          2. Shares: `min(risk_budget_usd / risk_per_share, slot_cap_usd / px)` (`floor` for whole shares)
          3. Fee realism & expectancy gate: `target_move_usd * shares >= edge_to_fee_multiple * round_trip_fee_usd`
             and `p * reward_r - (1 - p) - fee_r >= min_expectancy_r`.
        """
        px = signal.entry_price
        if px <= 0 or signal.atr_14 <= 0:
            return None, "Invalid entry price or 1d ATR"

        scale = max(0.25, min(1.0, position_scale))
        min_floor = max(self.cfg.min_stop_pct, 0.025)
        raw_stop_dist = max(self.cfg.initial_atr_1d_multiplier * signal.atr_14, px * min_floor)
        max_stop_dist = px * self.cfg.swing_max_hard_stop_pct
        risk_per_share = min(raw_stop_dist, max_stop_dist)
        initial_stop = round(px - risk_per_share, 2)
        risk_per_share = max(0.01, px - initial_stop)

        single_cap_pct = resolve_single_asset_cap_pct(tier, signal.sector)
        max_risk_budget_usd = account_equity_usd * tier.risk_per_trade_pct * scale
        max_notional_usd = min(available_cash_usd, account_equity_usd * single_cap_pct * scale)

        raw_shares = min(max_risk_budget_usd / risk_per_share, max_notional_usd / px)
        # Closed-form minimum lot floor: scales with risk budget at max daily stop (9%) so 6%-9% 1d stops
        # are never starved while blocking sub-scale scrap lots!
        eff_min_notional = min(
            tier.min_order_notional_usd * scale,
            max(100.0 * scale, (max_risk_budget_usd / max(0.01, self.cfg.swing_max_hard_stop_pct)) * 0.55),
        )
        if raw_shares >= 1.0:
            shares = float(math.floor(raw_shares))
        elif tier.allow_fractional_shares and raw_shares * px >= eff_min_notional:
            shares = round(min(0.99, raw_shares), 4)
        else:
            return None, "Insufficient buying power for >=1 share or fractional swing lot"

        notional_usd = shares * px
        if notional_usd < eff_min_notional:
            return None, f"Swing notional ${notional_usd:.2f} < floor ${eff_min_notional:.2f}"

        target_move_usd = max(5.0, self.cfg.chandelier_atr_1d_multiplier * 1.35) * signal.atr_14
        rt = self.fee_model.estimate_round_trip(
            shares=shares,
            entry_price=px,
            exit_price=px + target_move_usd,
            scale_out=False,
        )
        friction_usd = rt["total_friction_usd"]
        if target_move_usd * shares < tier.edge_to_fee_multiple * friction_usd:
            return None, "Swing edge-to-fee gate rejected"

        total_risk_usd = max(0.01, risk_per_share * shares)
        fee_r = friction_usd / total_risk_usd
        reward_r = target_move_usd / risk_per_share
        # Closed-form net expectancy at configured base win rate (`p * R - (1-p) - fee_R >= min_expectancy_r`)
        p = self.cfg.assumed_base_win_rate
        expectancy_r = (p * reward_r) - (1.0 - p) - fee_r
        if expectancy_r < self.cfg.min_expectancy_r:
            return None, f"Swing expectancy {expectancy_r:.2f}R < +{self.cfg.min_expectancy_r:.2f}R"

        limit_px = round(px * (1.0 + tier.order_protection_bps / 10000.0), 2)
        return (
            PositionPlan(
                symbol=signal.symbol,
                sector=signal.sector,
                shares=shares,
                entry_price=round(px, 2),
                limit_price=limit_px,
                initial_stop=initial_stop,
                risk_per_share=round(risk_per_share, 4),
                total_risk_usd=round(total_risk_usd, 2),
                notional_usd=round(notional_usd, 2),
                estimated_round_trip_fee_usd=round(friction_usd, 2),
                expected_reward_r=round(reward_r, 2),
                expectancy_r=round(expectancy_r, 3),
                setup=signal.setup,
            ),
            "APPROVED",
        )

    def step_daily_position(
        self,
        pos: OpenPosition,
        daily_bar: Bar,
        atr_1d: float,
        tier: TierProfile,
        upcoming_earnings: Optional[EarningsEvent] = None,
        is_new_day: bool = True,
        chandelier_atr_mult_override: Optional[float] = None,
    ) -> ExitAction:
        """
        Daily Multi-Week Swing Barrier Evaluator (Qlib `TopkDropout` Buffer-Hold Discipline):
          1. Conservative Gap-Aware Stop Check (`fill_px = min(open, current_stop)`)
          2. `BMO` (`T-1` close) vs `AMC` (`T-0` close) 3-Tier Pre-Earnings Profit-Cushion Rule:
             - `< +1.0R` -> Exit 100%
             - `+1.0R <= curr_r < +2.5R` -> Scale out 50% (with whole-share/notional guard) & arm breakeven
             - `>= +2.5R` -> Hold 100% on house money
          3. Breakeven Lift (`+1.5R`) + `1d` ATR Chandelier Upward Ratchet
          4. Multi-Week Daily Time Stop (`time_stop_trading_days: 14` if `< +0.25R`)
        """
        if is_new_day:
            pos.days_held += 1

        if daily_bar.low <= pos.current_stop:
            fill_px = (
                min(daily_bar.open, pos.current_stop)
                if daily_bar.open < pos.current_stop
                else pos.current_stop
            )
            if pos.current_stop > pos.entry_price:
                locked_r = (pos.current_stop - pos.entry_price) / max(0.01, pos.risk_per_share)
                reason = (
                    ExitReason.CHANDELIER_TRAIL
                    if locked_r >= 0.25 or (pos.highest_price - pos.entry_price) >= 1.5 * pos.risk_per_share
                    else ExitReason.BREAKEVEN_STOP
                )
            else:
                reason = ExitReason.INITIAL_ATR_STOP
            return ExitAction(
                should_exit=True,
                shares_to_sell=pos.shares,
                exit_price=round(fill_px, 2),
                reason=reason,
                updated_stop=pos.current_stop,
                note=f"Daily stop hit at ${fill_px:.2f} ({reason.value})",
            )

        if daily_bar.high > pos.highest_price:
            pos.highest_price = daily_bar.high

        peak_r = (pos.highest_price - pos.entry_price) / max(0.01, pos.risk_per_share)
        curr_r = (daily_bar.close - pos.entry_price) / max(0.01, pos.risk_per_share)
        bar_d = daily_bar_session_date(daily_bar.timestamp)

        # Check BMO (act on T-1 close) vs AMC (act on T-0 close) Pre-Earnings Cushion
        if upcoming_earnings is not None:
            rep_d = upcoming_earnings.report_date
            timing = (upcoming_earnings.timing or "UNKNOWN").upper()
            action_day = rep_d if timing == "AMC" else add_trading_days(rep_d, -1)
            rep_iso = rep_d.isoformat()
            if bar_d == action_day and pos.earnings_cushion_applied_date != rep_iso:
                pos.earnings_cushion_applied_date = rep_iso
                if curr_r < 1.0:
                    return ExitAction(
                        should_exit=True,
                        shares_to_sell=pos.shares,
                        exit_price=round(daily_bar.close, 2),
                        reason=ExitReason.PRE_EARNINGS_CUSHION,
                        updated_stop=pos.current_stop,
                        note=f"Pre-earnings ({timing} {rep_iso}) 100% exit: cushion {curr_r:+.2f}R < +1.00R",
                    )
                if curr_r < 2.5:
                    sell_qty = float(math.floor(pos.shares * 0.50))
                    if sell_qty >= 1.0 and (sell_qty * daily_bar.close) >= min(1000.0, tier.min_scale_out_notional_usd):
                        rt_ps = (
                            self.fee_model.estimate_round_trip(pos.initial_shares, pos.entry_price)["total_friction_usd"]
                            / max(1e-6, pos.initial_shares)
                        )
                        pos.current_stop = max(pos.current_stop, round(pos.entry_price + rt_ps + 0.02, 2))
                        pos.breakeven_armed = True
                        pos.scaled_out = True
                        return ExitAction(
                            should_exit=True,
                            shares_to_sell=sell_qty,
                            exit_price=round(daily_bar.close, 2),
                            reason=ExitReason.PRE_EARNINGS_CUSHION,
                            updated_stop=pos.current_stop,
                            note=f"Pre-earnings ({timing} {rep_iso}) 50% house-money scale-out at {curr_r:+.2f}R",
                        )
                    # Position too small to split into two whole-share legs (< +2.5R): exit 100% rather than gambling full lot!
                    return ExitAction(
                        should_exit=True,
                        shares_to_sell=pos.shares,
                        exit_price=round(daily_bar.close, 2),
                        reason=ExitReason.PRE_EARNINGS_CUSHION,
                        updated_stop=pos.current_stop,
                        note=f"Pre-earnings ({timing} {rep_iso}) un-splittable lot 100% exit at {curr_r:+.2f}R (< +2.50R)",
                    )

        # Breakeven + Chandelier 1d ATR upward ratchet
        if peak_r >= self.cfg.breakeven_trigger_r:
            rt_fee = self.fee_model.estimate_round_trip(pos.shares, pos.entry_price)["total_friction_usd"]
            be_px = round(pos.entry_price + (rt_fee / max(0.01, pos.shares)) + 0.02, 2)
            if be_px < daily_bar.close:
                pos.current_stop = max(pos.current_stop, be_px)
                pos.breakeven_armed = True

        if pos.breakeven_armed and atr_1d > 0:
            chand_mult = (
                chandelier_atr_mult_override
                if chandelier_atr_mult_override is not None and chandelier_atr_mult_override > 0
                else self.cfg.chandelier_atr_1d_multiplier
            )
            chand_stop = round(pos.highest_price - chand_mult * atr_1d, 2)
            if peak_r >= 2.2:
                floor_stop = round(
                    pos.entry_price + self.cfg.profit_lock_floor_ratio * (pos.highest_price - pos.entry_price),
                    2,
                )
                chand_stop = max(chand_stop, floor_stop)
            if chand_stop < daily_bar.close:
                pos.current_stop = max(pos.current_stop, chand_stop)

        # Multi-Week Daily Time Barrier (`time_stop_trading_days` ~ 14 trading days)
        if (
            not pos.breakeven_armed
            and pos.days_held >= self.cfg.time_stop_trading_days
            and curr_r < 0.25
        ):
            return ExitAction(
                should_exit=True,
                shares_to_sell=pos.shares,
                exit_price=round(daily_bar.close, 2),
                reason=ExitReason.TIME_BARRIER,
                updated_stop=pos.current_stop,
                note=f"Daily time stop: {pos.days_held}d held with {curr_r:+.2f}R (< +0.25R)",
            )

        return ExitAction(
            should_exit=False,
            shares_to_sell=0.0,
            exit_price=0.0,
            reason=None,
            updated_stop=pos.current_stop,
        )
