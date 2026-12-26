from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import date
from typing import Collection, List, Mapping, Optional, Sequence, Set

from zy_quant.config import EntryConfig, RegimeConfig, SwingPipelineConfig
from zy_quant.intel.market_hours import (
    count_trading_days_between,
    daily_bar_session_date,
)
from zy_quant.models import (
    Bar,
    EarningsEvent,
    EntrySignal,
    RegimeLight,
    RegimeSnapshot,
    SetupType,
)
from zy_quant.strategy.indicators import (
    compute_ema_series,
    compute_rvol_series,
    compute_sma,
    compute_wilder_atr_series,
)


def _bar_et_date(b: Bar) -> date:
    return daily_bar_session_date(b.timestamp)


def _normalize_allowed_setups(
    allowed_setups: Optional[Collection[SetupType | str]],
) -> Optional[Set[SetupType]]:
    if allowed_setups is None:
        return None
    normalized: Set[SetupType] = set()
    for item in allowed_setups:
        if isinstance(item, SetupType):
            normalized.add(item)
        else:
            normalized.add(SetupType(str(item).strip().upper()))
    return normalized


def build_strictly_causal_daily_series(
    daily_bars: Sequence[Bar],
    as_of_date: date,
    partial_today_bar: Optional[Bar] = None,
    include_completed_as_of: bool = False,
) -> List[Bar]:
    """
    Zero-lookahead causal daily series builder (requires `daily_bars` sorted chronologically ascending):
      - Default (`include_completed_as_of=False`, used in live 15:40 ET Phase 3 & Hybrid Clock):
        retains ONLY `bar_date < as_of_date` (`bisect_left` semantics!) and appends `partial_today_bar`
        built strictly from `[09:30 ET .. decision_ts]`. Mutating `as_of_date`'s 16:00 ET `1d` bar
        has ZERO effect!
      - `include_completed_as_of=True` (used ONLY at `as_of_date` post-close when generating
        orders queued for `T+1` next-day open in pure `1d` backtesting): retains `bar_date <= as_of_date`.
    """
    if include_completed_as_of:
        end_idx = bisect_right(daily_bars, as_of_date, key=_bar_et_date)
        if end_idx == 0 or _bar_et_date(daily_bars[end_idx - 1]) != as_of_date:
            return []
        return list(daily_bars[:end_idx])
    end_idx = bisect_left(daily_bars, as_of_date, key=_bar_et_date)
    base = list(daily_bars[:end_idx])
    if partial_today_bar is not None and _bar_et_date(partial_today_bar) == as_of_date:
        base.append(partial_today_bar)
    return base


class DailySwingSignalEngine:
    """
    Multi-Week Institutional Daily Swing Signal Engine (`swing_1d`):
      - Production Setup (`G8` 2021-2026 Verified Anchor):
        `DONCHIAN_20D_RS`: Stage-2 relative-strength leader (`RS_60d vs QQQ >= +6%`,
        `RS_20d vs QQQ >= +2%`) breaking above prior 20-day closing high on institutional
        volume expansion (`RVOL_1d >= 1.20x`) with a strong close (`>= 60%` of daily range),
        gated by the `+14cd / 10td` pre-earnings entry blackout.
      - Empirically Pruned under `G8` Multi-Cycle Ablation (`2021-01-04..2026-11-30`,
        `tier_25k MARGIN + SGOV`, PIT universe, 2,537 historical earnings):
        `VCP_PIVOT_BREAKOUT` (standalone PF 0.99, marginal -0.11 PF / -12.67pp),
        `DAILY_PULLBACK_EMA21` (marginal -0.25 PF / +8.24pp MaxDD), and
        `PEAD_CONTINUATION` (marginal -0.10 PF / -6.81pp, 0/4 regimes passed).
        `DONCHIAN_20D_RS` standalone (+62.54%, PF 1.61, MaxDD 11.30%, 187 trades)
        outperformed All-4 combined (+52.86%, PF 1.42, MaxDD 18.41%).
    """

    mode = "swing_1d"

    def __init__(
        self,
        entry_cfg: EntryConfig,
        regime_cfg: RegimeConfig,
        swing_cfg: Optional[SwingPipelineConfig] = None,
        allowed_setups: Optional[Collection[SetupType | str]] = None,
    ) -> None:
        from zy_quant.intel.regime import DailyRegimeDetector

        self.entry_cfg = entry_cfg
        self.swing_cfg = swing_cfg or SwingPipelineConfig()
        self.allowed_setups: Optional[Set[SetupType]] = _normalize_allowed_setups(allowed_setups)
        self.regime_detector = DailyRegimeDetector(regime_cfg, self.swing_cfg)

    def _is_setup_allowed(
        self,
        setup: SetupType,
        allowed_override: Optional[Set[SetupType]] = None,
        *,
        has_override: bool = False,
    ) -> bool:
        active = allowed_override if has_override else self.allowed_setups
        return active is None or setup in active

    def evaluate_regime(
        self,
        qqq_daily: Sequence[Bar],
        spy_daily: Sequence[Bar],
        universe_daily: Optional[Mapping[str, Sequence[Bar]]] = None,
        as_of_date: Optional[date] = None,
        qqq_partial_bar: Optional[Bar] = None,
        spy_partial_bar: Optional[Bar] = None,
        universe_partial_bars: Optional[Mapping[str, Optional[Bar]]] = None,
        vix_level: Optional[float] = None,
        include_completed_as_of: bool = False,
        use_adaptive_vol: Optional[bool] = None,
    ) -> RegimeSnapshot:
        return self.regime_detector.evaluate_daily(
            qqq_daily=qqq_daily,
            spy_daily=spy_daily,
            universe_daily=universe_daily,
            as_of_date=as_of_date,
            qqq_partial_bar=qqq_partial_bar,
            spy_partial_bar=spy_partial_bar,
            universe_partial_bars=universe_partial_bars,
            vix_level=vix_level,
            include_completed_as_of=include_completed_as_of,
            use_adaptive_vol=use_adaptive_vol,
        )

    def evaluate_entry(
        self,
        symbol: str,
        sector: str,
        regime_light: RegimeLight,
        watchlist_score: float,
        stock_daily_bars: Sequence[Bar],
        qqq_daily_bars: Sequence[Bar],
        as_of_date: date,
        partial_today_bar: Optional[Bar] = None,
        qqq_partial_bar: Optional[Bar] = None,
        recent_earnings: Optional[EarningsEvent] = None,
        include_completed_as_of: bool = False,
        upcoming_earnings: Optional[EarningsEvent] = None,
        past_earnings: Optional[EarningsEvent] = None,
        allowed_setups: Optional[Collection[SetupType | str]] = None,
    ) -> Optional[EntrySignal]:
        if regime_light == RegimeLight.RED:
            return None

        has_setup_override = allowed_setups is not None
        eff_allowed = (
            _normalize_allowed_setups(allowed_setups)
            if has_setup_override
            else self.allowed_setups
        )
        if not self._is_setup_allowed(
            SetupType.DONCHIAN_20D_RS, eff_allowed, has_override=has_setup_override
        ):
            return None

        _ = past_earnings

        s_bars = build_strictly_causal_daily_series(
            stock_daily_bars,
            as_of_date=as_of_date,
            partial_today_bar=partial_today_bar,
            include_completed_as_of=include_completed_as_of,
        )
        q_bars = build_strictly_causal_daily_series(
            qqq_daily_bars,
            as_of_date=as_of_date,
            partial_today_bar=qqq_partial_bar,
            include_completed_as_of=include_completed_as_of,
        )

        if len(s_bars) < 55 or len(q_bars) < 25:
            return None

        eff_upcoming = (
            upcoming_earnings
            if upcoming_earnings is not None
            else (
                recent_earnings
                if recent_earnings is not None and recent_earnings.report_date >= as_of_date
                else None
            )
        )

        # Pre-earnings entry buffer veto (strictly `<` 10 trading days or `<` 14 calendar days)
        if eff_upcoming is not None and eff_upcoming.report_date >= as_of_date:
            cal_days = (eff_upcoming.report_date - as_of_date).days
            pre_cal = self.swing_cfg.pre_earnings_buffer_calendar_days
            pre_trd = self.swing_cfg.pre_earnings_buffer_trading_days
            if cal_days < pre_cal:
                return None
            if cal_days <= max(pre_cal, pre_trd * 2 + 6):
                trd_days = count_trading_days_between(as_of_date, eff_upcoming.report_date)
                if trd_days < pre_trd:
                    return None

        closes = [b.close for b in s_bars]
        curr = s_bars[-1]
        prev = s_bars[-2]
        sma50 = compute_sma(closes, 50)
        sma200 = compute_sma(closes, min(200, len(closes)))
        ema21 = compute_ema_series(closes, 21)[-1]
        atrs_14 = compute_wilder_atr_series(s_bars, 14)
        atr_now = atrs_14[-1]
        rvol_now = compute_rvol_series(s_bars, lookback=20)[-1]

        # Stage-2 alignment check: stock must hold above rising/supportive SMA50 & SMA200
        if curr.close < sma50 or ema21 < sma50 * 0.985 or curr.close < sma200 * 0.98:
            return None

        # Relative strength vs QQQ (20d & 60d)
        s_ret_20 = (curr.close - s_bars[-21].close) / max(0.01, s_bars[-21].close)
        q_lb_20 = min(20, len(q_bars) - 1)
        q_ret_20 = (q_bars[-1].close - q_bars[-1 - q_lb_20].close) / max(0.01, q_bars[-1 - q_lb_20].close)
        rs_20 = s_ret_20 - q_ret_20

        s_lb_60 = min(60, len(s_bars) - 1)
        q_lb_60 = min(60, len(q_bars) - 1)
        rs_60 = (
            (curr.close - s_bars[-1 - s_lb_60].close) / max(0.01, s_bars[-1 - s_lb_60].close)
        ) - (
            (q_bars[-1].close - q_bars[-1 - q_lb_60].close) / max(0.01, q_bars[-1 - q_lb_60].close)
        )

        # In YELLOW caution regime, restrict strictly to independent alpha leaders beating QQQ >= +3%
        if regime_light == RegimeLight.YELLOW and rs_20 < max(0.03, self.entry_cfg.yellow_min_rs_outperformance):
            return None

        # --- Production Setup (G8 2021-2026 Verified Anchor): 20-Day Donchian RS Breakout ---
        prior_20 = s_bars[-21:-1]
        strong_close_in_range = (curr.close - curr.low) >= 0.60 * max(0.01, curr.high - curr.low)
        highest_close_20 = max(b.close for b in prior_20)
        if (
            rs_60 >= 0.06
            and rs_20 >= 0.02
            and curr.close > highest_close_20
            and prev.close <= highest_close_20
            and rvol_now >= 1.20
            and strong_close_in_range
        ):
            return EntrySignal(
                symbol=symbol,
                sector=sector,
                setup=SetupType.DONCHIAN_20D_RS,
                timestamp=curr.timestamp,
                entry_price=curr.close,
                atr_14=atr_now,
                vwap=ema21,
                rvol=round(rvol_now, 2),
                watchlist_score=watchlist_score,
                rationale=(
                    f"[{regime_light.value}] 20d Donchian RS breakout > ${highest_close_20:.2f} "
                    f"(RS60={rs_60*100:+.1f}%, RVOL={rvol_now:.2f}x)"
                ),
            )

        return None
