from __future__ import annotations

import math
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timezone
from typing import Mapping, Optional, Sequence

from zy_quant.config import RegimeConfig, SwingPipelineConfig
from zy_quant.intel.market_hours import daily_bar_session_date
from zy_quant.models import Bar, RegimeLight, RegimeSnapshot
from zy_quant.strategy.indicators import compute_sma


class DailyRegimeDetector:
    """
    Multi-Week Swing Macro & Market-Breadth Regime Detector (`QQQ / SPY` vs `SMA50 / SMA200`
    + 100-stock Universe Breadth `% > SMA50` + annualized 20-day realized volatility):
      - Strictly causal: slices daily bars `< as_of_date` (`bisect_left` semantics) + optional
        `partial_1d_bar` built from `[09:30 ET .. decision_ts]`.
    """

    def __init__(
        self,
        regime_cfg: Optional[RegimeConfig] = None,
        swing_cfg: Optional[SwingPipelineConfig] = None,
        use_adaptive_vol: bool = False,
    ) -> None:
        self.cfg = regime_cfg or RegimeConfig()
        self.swing_cfg = swing_cfg or SwingPipelineConfig()
        self.use_adaptive_vol = bool(use_adaptive_vol)

    @staticmethod
    def _et_date(b: Bar) -> date:
        return daily_bar_session_date(b.timestamp)

    def _slice_causal(
        self,
        bars: Sequence[Bar],
        as_of_date: Optional[date],
        partial_bar: Optional[Bar],
        include_completed_as_of: bool,
        max_tail: Optional[int] = None,
    ) -> list[Bar]:
        if as_of_date is None:
            out = list(bars[-max_tail:]) if (max_tail and len(bars) > max_tail) else list(bars)
            return out
        if include_completed_as_of:
            end_idx = bisect_right(bars, as_of_date, key=self._et_date)
            start_idx = max(0, end_idx - max_tail) if max_tail else 0
            return list(bars[start_idx:end_idx])
        end_idx = bisect_left(bars, as_of_date, key=self._et_date)
        start_idx = max(0, end_idx - max_tail) if max_tail else 0
        out = list(bars[start_idx:end_idx])
        if partial_bar is not None and self._et_date(partial_bar) == as_of_date:
            out.append(partial_bar)
        return out

    def evaluate_daily(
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
        now = datetime.now(timezone.utc)
        q_bars = self._slice_causal(qqq_daily, as_of_date, qqq_partial_bar, include_completed_as_of)
        s_bars = self._slice_causal(spy_daily, as_of_date, spy_partial_bar, include_completed_as_of)

        if len(q_bars) < 20:
            return RegimeSnapshot(
                light=RegimeLight.RED,
                qqq_price=0.0,
                qqq_vwap=0.0,
                qqq_sma20=0.0,
                qqq_intraday_return=0.0,
                spy_price=0.0,
                spy_sma20=0.0,
                vix_level=vix_level or 20.0,
                recommended_scan_minutes=self.cfg.rest_watchlist_interval_minutes,
                reason="Insufficient daily benchmark history — fail-closed RED",
                evaluated_at=now,
            )

        q_closes = [b.close for b in q_bars]
        q_px = q_closes[-1]
        q_sma20 = compute_sma(q_closes, 20)
        q_sma50 = compute_sma(q_closes, self.swing_cfg.daily_sma_fast)
        q_sma200 = compute_sma(q_closes, min(self.swing_cfg.daily_sma_slow, len(q_closes)))
        prev_c = q_closes[-2] if len(q_closes) >= 2 else q_bars[-1].open
        day_ret = (q_px - prev_c) / max(0.01, prev_c)

        s_closes = [b.close for b in s_bars] if s_bars else q_closes
        s_px = s_closes[-1]
        s_sma20 = compute_sma(s_closes, 20)
        s_sma50 = compute_sma(s_closes, self.swing_cfg.daily_sma_fast)
        s_sma200 = compute_sma(s_closes, min(self.swing_cfg.daily_sma_slow, len(s_closes)))

        breadth_pct = 55.0
        if universe_daily:
            above_50 = 0
            counted = 0
            for sym, ubars in universe_daily.items():
                if sym in ("QQQ", "SPY", "SGOV", "BIL"):
                    continue
                u_part = universe_partial_bars.get(sym) if universe_partial_bars else None
                u_slice = self._slice_causal(ubars, as_of_date, u_part, include_completed_as_of, max_tail=55)
                if len(u_slice) >= 25:
                    counted += 1
                    u_c = [x.close for x in u_slice]
                    if u_c[-1] >= compute_sma(u_c, min(50, len(u_c))):
                        above_50 += 1
            if counted >= 5:
                breadth_pct = round((above_50 / float(counted)) * 100.0, 1)

        if vix_level is not None and vix_level > 0:
            vol_est = vix_level
        else:
            vol_est = 18.0
            if len(q_closes) >= 21:
                rets = [
                    math.log(q_closes[i] / q_closes[i - 1])
                    for i in range(len(q_closes) - 20, len(q_closes))
                    if q_closes[i - 1] > 0
                ]
                if len(rets) >= 10:
                    m_r = sum(rets) / len(rets)
                    var_r = sum((r - m_r) ** 2 for r in rets) / (len(rets) - 1)
                    vol_est = round(max(11.0, min(80.0, math.sqrt(var_r * 252.0) * 100.0 * 1.10)), 2)

        adaptive_enabled = self.use_adaptive_vol if use_adaptive_vol is None else bool(use_adaptive_vol)
        if adaptive_enabled:
            from zy_quant.strategy.adaptive import compute_adaptive_vol_thresholds

            yellow_thresh, red_thresh = compute_adaptive_vol_thresholds(
                q_closes,
                fallback_yellow=self.cfg.vix_yellow_threshold,
                fallback_red=self.cfg.vix_red_threshold,
            )
        else:
            yellow_thresh = self.cfg.vix_yellow_threshold
            red_thresh = self.cfg.vix_red_threshold

        if vol_est >= red_thresh or (
            q_px < q_sma200 and s_px < s_sma200 and breadth_pct < self.swing_cfg.breadth_red_pct
        ):
            return RegimeSnapshot(
                light=RegimeLight.RED,
                qqq_price=q_px,
                qqq_vwap=q_sma20,
                qqq_sma20=q_sma20,
                qqq_intraday_return=day_ret,
                spy_price=s_px,
                spy_sma20=s_sma20,
                vix_level=vol_est,
                recommended_scan_minutes=self.cfg.rest_watchlist_interval_minutes,
                reason=(
                    f"Bearish macro regime (QQQ ${q_px:.2f} < SMA200 ${q_sma200:.2f}, "
                    f"Breadth {breadth_pct:.0f}%, Vol {vol_est:.1f}) -> Cash defense"
                ),
                evaluated_at=now,
                qqq_sma50=round(q_sma50, 2),
                qqq_sma200=round(q_sma200, 2),
                spy_sma50=round(s_sma50, 2),
                spy_sma200=round(s_sma200, 2),
                breadth_above_sma50_pct=breadth_pct,
            )

        if (
            q_px >= q_sma50
            and (q_sma50 >= q_sma200 * 0.995 or breadth_pct >= self.swing_cfg.breadth_green_pct)
            and vol_est < yellow_thresh
        ):
            return RegimeSnapshot(
                light=RegimeLight.GREEN,
                qqq_price=q_px,
                qqq_vwap=q_sma20,
                qqq_sma20=q_sma20,
                qqq_intraday_return=day_ret,
                spy_price=s_px,
                spy_sma20=s_sma20,
                vix_level=vol_est,
                recommended_scan_minutes=self.cfg.green_scan_interval_minutes,
                reason=(
                    f"Bullish swing regime (QQQ >= SMA50 ${q_sma50:.2f}, "
                    f"Breadth {breadth_pct:.0f}% > SMA50, Vol {vol_est:.1f}) -> Full swing capacity"
                ),
                evaluated_at=now,
                qqq_sma50=round(q_sma50, 2),
                qqq_sma200=round(q_sma200, 2),
                spy_sma50=round(s_sma50, 2),
                spy_sma200=round(s_sma200, 2),
                breadth_above_sma50_pct=breadth_pct,
            )

        return RegimeSnapshot(
            light=RegimeLight.YELLOW,
            qqq_price=q_px,
            qqq_vwap=q_sma20,
            qqq_sma20=q_sma20,
            qqq_intraday_return=day_ret,
            spy_price=s_px,
            spy_sma20=s_sma20,
            vix_level=vol_est,
            recommended_scan_minutes=self.cfg.yellow_watchlist_interval_minutes,
            reason=(
                f"Selective rotation regime (QQQ ${q_px:.2f} vs SMA50 ${q_sma50:.2f}, "
                f"Breadth {breadth_pct:.0f}%) -> Independent RS leaders only"
            ),
            evaluated_at=now,
            qqq_sma50=round(q_sma50, 2),
            qqq_sma200=round(q_sma200, 2),
            spy_sma50=round(s_sma50, 2),
            spy_sma200=round(s_sma200, 2),
            breadth_above_sma50_pct=breadth_pct,
        )
