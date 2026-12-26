from __future__ import annotations

import math
from typing import List, Sequence


def _linear_quantile(sorted_values: Sequence[float], q: float) -> float:
    """Empirical linear-interpolation quantile (matches numpy.quantile default)."""
    n = len(sorted_values)
    if n == 0:
        return 0.0
    if n == 1:
        return float(sorted_values[0])
    q_clamped = max(0.0, min(1.0, float(q)))
    pos = q_clamped * (n - 1)
    lo = int(math.floor(pos))
    hi = min(n - 1, lo + 1)
    frac = pos - lo
    return float(sorted_values[lo]) * (1.0 - frac) + float(sorted_values[hi]) * frac


def compute_adaptive_vol_thresholds(
    daily_closes: Sequence[float],
    window: int = 252,
    vol_lookback: int = 20,
    yellow_quantile: float = 0.80,
    red_quantile: float = 0.95,
    fallback_yellow: float = 28.0,
    fallback_red: float = 38.0,
) -> tuple[float, float]:
    """
    Strictly causal challenger adaptive volatility thresholds for `DailyRegimeDetector`.

    Computes rolling `vol_lookback`-day annualized log-return realized volatility
    (`sqrt(var * 252) * 100 * 1.10`, clamped to `[11.0, 80.0]`) over the trailing
    `window` completed points of `daily_closes`, then returns clamped empirical
    `(yellow_quantile, red_quantile)` thresholds. Falls back to `(fallback_yellow, fallback_red)`
    whenever fewer than `max(60, vol_lookback * 2)` rolling volatility samples exist.
    """
    if vol_lookback < 2 or window < 2:
        return (fallback_yellow, fallback_red)

    tail = daily_closes[-window:] if len(daily_closes) > window else daily_closes
    if len(tail) < vol_lookback + 1:
        return (fallback_yellow, fallback_red)

    rets: List[float] = []
    for i in range(1, len(tail)):
        prev_c = float(tail[i - 1])
        curr_c = float(tail[i])
        if prev_c > 0.0 and curr_c > 0.0:
            rets.append(math.log(curr_c / prev_c))

    min_samples = max(60, vol_lookback * 2)
    if len(rets) < vol_lookback:
        return (fallback_yellow, fallback_red)

    vols: List[float] = []
    denom = float(vol_lookback - 1)
    for end in range(vol_lookback, len(rets) + 1):
        win = rets[end - vol_lookback : end]
        mean_r = sum(win) / float(vol_lookback)
        var_r = sum((r - mean_r) ** 2 for r in win) / denom
        vol_est = max(11.0, min(80.0, math.sqrt(var_r * 252.0) * 100.0 * 1.10))
        vols.append(vol_est)

    if len(vols) < min_samples:
        return (fallback_yellow, fallback_red)

    vols.sort()
    raw_q80 = _linear_quantile(vols, yellow_quantile)
    raw_q95 = _linear_quantile(vols, red_quantile)
    q80 = max(14.0, min(40.0, raw_q80))
    q95 = max(q80 + 4.0, min(65.0, raw_q95))
    return (round(q80, 2), round(q95, 2))


def compute_daily_efficiency_atr_mult(
    daily_closes: Sequence[float],
    lookback: int = 20,
    min_mult: float = 3.0,
    max_mult: float = 5.0,
    base_mult: float = 4.0,
) -> float:
    """
    Strictly causal challenger Kaufman Efficiency Ratio (`ER`) Chandelier ATR multiplier.

    Maps 20-day directional efficiency `ER = |C[-1] - C[-1-L]| / sum(|C[i] - C[i-1]|)`
    linearly into `[min_mult, max_mult]`: smooth trends (`ER -> 1.0`) widen to `max_mult`
    to stay with multi-week runners, while choppy mean-reverting tapes (`ER -> 0.0`)
    tighten to `min_mult`. Returns `base_mult` on insufficient or flat history.
    """
    if lookback < 1 or len(daily_closes) < lookback + 1:
        return base_mult

    direction = abs(float(daily_closes[-1]) - float(daily_closes[-1 - lookback]))
    path_sum = sum(
        abs(float(daily_closes[i]) - float(daily_closes[i - 1]))
        for i in range(len(daily_closes) - lookback, len(daily_closes))
    )
    if path_sum <= 1e-12:
        return base_mult

    er = max(0.0, min(1.0, direction / path_sum))
    return round(min_mult + er * (max_mult - min_mult), 4)
