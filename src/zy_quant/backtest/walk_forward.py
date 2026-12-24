from __future__ import annotations

import itertools
import math
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from typing import Any, Collection, Dict, List, Mapping, Optional, Sequence, Tuple

from zy_quant.backtest.engine import BacktestEngine, BacktestResult
from zy_quant.config import AppSettings
from zy_quant.fees import FeeModelProtocol, SchwabZeroFeeModel
from zy_quant.gateway.base import MarketDataAdapter
from zy_quant.intel.earnings_calendar import HistoricalEarningsStore
from zy_quant.intel.universe_manager import PointInTimeUniverseFilter
from zy_quant.models import Bar, SetupType

FULL_CYCLE_WINDOW: Tuple[str, str, str] = ("full_2021_2026", "2021-01-01", "2026-11-30")

REGIME_WINDOWS: List[Tuple[str, str, str]] = [
    ("2021_bull", "2021-01-01", "2021-12-31"),
    ("2022_bear", "2022-01-01", "2022-12-31"),
    ("2023_2024_recovery", "2023-01-01", "2024-12-31"),
    ("2025_2026_ai_cycle", "2025-01-01", "2026-11-30"),
]

WALK_FORWARD_FOLDS: List[Tuple[str, str, str]] = [
    ("frozen_train", "2021-01-01", "2023-12-31"),
    ("out_of_sample", "2024-01-01", "2024-12-31"),
    ("holdout", "2025-01-01", "2026-11-30"),
]

ACTIVE_SWING_SETUPS: Tuple[SetupType, ...] = (SetupType.DONCHIAN_20D_RS,)

SWING_SETUPS: Tuple[SetupType, ...] = ACTIVE_SWING_SETUPS


@dataclass(frozen=True)
class DrawdownEpisode:
    peak_date: str
    trough_date: str
    recovery_date: Optional[str]
    depth_pct: float
    underwater_trading_days: int


def compute_drawdown_xray(
    equity_curve: Sequence[Dict[str, Any]],
    daily_equity_exact: Optional[Sequence[float]] = None,
) -> Dict[str, Any]:
    """
    Identifies every peak -> trough -> recovery drawdown episode in trading-day space,
    closing any unrecovered trailing drawdown at end-of-window with `recovery_date=None`
    and `underwater_trading_days = (n - 1) - peak_idx`.
    """
    n = len(equity_curve)
    if n == 0:
        return {
            "top_5_episodes": [],
            "max_underwater_trading_days": 0,
            "total_episodes": 0,
        }

    use_exact = daily_equity_exact is not None and len(daily_equity_exact) == n
    dates: List[str] = [
        str(row.get("date") or str(row.get("timestamp", ""))[:10])
        for row in equity_curve
    ]
    eqs: List[float] = [
        float(daily_equity_exact[i]) if (use_exact and daily_equity_exact is not None) else float(row["equity_usd"])
        for i, row in enumerate(equity_curve)
    ]

    episodes: List[DrawdownEpisode] = []
    peak_eq = eqs[0]
    peak_idx = 0
    in_dd = False
    trough_eq = eqs[0]
    trough_idx = 0

    for i in range(1, n):
        eq = eqs[i]
        if eq >= peak_eq - 1e-12:
            if in_dd:
                depth = ((peak_eq - trough_eq) / peak_eq) * 100.0 if peak_eq > 0 else 0.0
                episodes.append(
                    DrawdownEpisode(
                        peak_date=dates[peak_idx],
                        trough_date=dates[trough_idx],
                        recovery_date=dates[i],
                        depth_pct=round(depth, 2),
                        underwater_trading_days=i - peak_idx,
                    )
                )
                in_dd = False
            peak_eq = eq
            peak_idx = i
            trough_eq = eq
            trough_idx = i
        else:
            if not in_dd:
                in_dd = True
                trough_eq = eq
                trough_idx = i
            elif eq < trough_eq:
                trough_eq = eq
                trough_idx = i

    if in_dd:
        depth = ((peak_eq - trough_eq) / peak_eq) * 100.0 if peak_eq > 0 else 0.0
        episodes.append(
            DrawdownEpisode(
                peak_date=dates[peak_idx],
                trough_date=dates[trough_idx],
                recovery_date=None,
                depth_pct=round(depth, 2),
                underwater_trading_days=(n - 1) - peak_idx,
            )
        )

    ranked = sorted(
        episodes,
        key=lambda e: (-e.depth_pct, -e.underwater_trading_days, e.peak_date),
    )
    top_5 = ranked[:5]
    max_uw = max((e.underwater_trading_days for e in episodes), default=0)
    return {
        "top_5_episodes": [asdict(e) for e in top_5],
        "max_underwater_trading_days": max_uw,
        "total_episodes": len(episodes),
    }


def compute_euler_holding_volatility(
    initial_equity_usd: float,
    daily_equity_exact: Sequence[float],
    daily_symbol_pnl: Sequence[Mapping[str, float]],
) -> Dict[str, Any]:
    """
    Closed-form Euler covariance decomposition of annualized portfolio return volatility:
        sigma_p = sqrt(Var(r_p)) * sqrt(252) * 100
        comp_i  = (Cov(c_i, r_p) / sqrt(Var(r_p))) * sqrt(252) * 100
    where r_p[t] = sum_i c_i[t] identically, guaranteeing sum_i comp_i == sigma_p to machine precision.
    """
    n = min(len(daily_equity_exact), len(daily_symbol_pnl))
    if n < 2 or initial_equity_usd <= 0.0:
        return {
            "portfolio_vol_ann_pct": 0.0,
            "holding_vol_contributions_pct": {},
            "reconciliation_error_pct": 0.0,
        }

    all_syms = sorted({s for day_map in daily_symbol_pnl[:n] for s in day_map.keys()})
    r_p: List[float] = []
    c_by_sym: Dict[str, List[float]] = {s: [] for s in all_syms}

    prev_eq = float(initial_equity_usd)
    for t in range(n):
        eq_t = float(daily_equity_exact[t])
        denom = prev_eq if prev_eq > 0.0 else 1.0
        r_p.append((eq_t - prev_eq) / denom)
        day_map = daily_symbol_pnl[t]
        for s in all_syms:
            c_by_sym[s].append(float(day_map.get(s, 0.0)) / denom)
        prev_eq = eq_t

    mean_p = sum(r_p) / n
    var_p = sum((x - mean_p) ** 2 for x in r_p) / (n - 1)
    if var_p <= 1e-18:
        return {
            "portfolio_vol_ann_pct": 0.0,
            "holding_vol_contributions_pct": {},
            "reconciliation_error_pct": 0.0,
        }

    sigma_p = math.sqrt(var_p)
    ann_scale = math.sqrt(252.0) * 100.0
    port_vol = sigma_p * ann_scale

    raw_contribs: Dict[str, float] = {}
    for s in all_syms:
        cs = c_by_sym[s]
        mean_s = sum(cs) / n
        cov_s = sum((cs[t] - mean_s) * (r_p[t] - mean_p) for t in range(n)) / (n - 1)
        raw_contribs[s] = (cov_s / sigma_p) * ann_scale

    sorted_contribs = dict(
        sorted(raw_contribs.items(), key=lambda kv: (-abs(kv[1]), kv[0]))
    )
    recon_err = abs(sum(sorted_contribs.values()) - port_vol)
    return {
        "portfolio_vol_ann_pct": port_vol,
        "holding_vol_contributions_pct": sorted_contribs,
        "reconciliation_error_pct": recon_err,
    }


def compute_open_anchored_benchmark_returns(
    benchmark_bars_summary: Mapping[str, Mapping[str, Any]],
) -> Dict[str, float]:
    """Anchors QQQ/SPY benchmark returns strictly to the first evaluated session open."""
    out: Dict[str, float] = {}
    for sym in ("QQQ", "SPY"):
        info = benchmark_bars_summary.get(sym)
        if not info:
            continue
        first_open = float(info.get("first_open") or 0.0)
        last_close = float(info.get("last_close") or 0.0)
        if first_open > 0.0:
            out[sym] = round(((last_close / first_open) - 1.0) * 100.0, 2)
    return out


def build_risk_xray(result: BacktestResult) -> Dict[str, Any]:
    """Builds the unified Risk X-Ray diagnostic payload for a completed BacktestResult."""
    dd = compute_drawdown_xray(
        result.equity_curve,
        daily_equity_exact=result.daily_equity_exact if result.daily_equity_exact else None,
    )
    vol = compute_euler_holding_volatility(
        initial_equity_usd=result.initial_equity_usd,
        daily_equity_exact=result.daily_equity_exact,
        daily_symbol_pnl=result.daily_symbol_pnl,
    )
    bench = compute_open_anchored_benchmark_returns(result.benchmark_bars_summary)
    return {
        "drawdown": dd,
        "volatility": vol,
        "benchmarks_open_anchored_pct": bench,
        "benchmark_bars_summary": dict(result.benchmark_bars_summary),
    }


def preload_walk_forward_batch_1d(
    settings: AppSettings,
    data_adapter: MarketDataAdapter,
    pit_filter: Optional[PointInTimeUniverseFilter] = None,
    symbols: Optional[Sequence[str]] = None,
    start_date: str = "2019-12-01",
    end_date: str = "2026-11-30",
) -> Dict[str, List[Bar]]:
    """Preloads 1d bars once across 2019-12-01..2026-11-30 to eliminate redundant SQLite scans."""
    sweep_cfg = settings.strategy_cfg.cash_sweep
    sweep_sym = (sweep_cfg.symbol or "SGOV").strip().upper()
    if symbols is not None:
        target_syms = [s.strip().upper() for s in symbols if s and s.strip()]
    else:
        target_syms = [
            u.symbol.strip().upper()
            for u in settings.watchlist_cfg.universe
            if u.sector != "Broad_ETF"
        ]
        if pit_filter is not None and pit_filter.enabled:
            target_syms.extend(pit_filter.all_symbols())

    all_syms = list(
        dict.fromkeys(
            ["QQQ", "SPY", *([sweep_sym] if sweep_cfg.enabled else []), *target_syms]
        )
    )
    start_d = date.fromisoformat(start_date[:10])
    end_d = date.fromisoformat(end_date[:10])
    start_dt = datetime(start_d.year, start_d.month, start_d.day, 0, 0, 0, tzinfo=timezone.utc)
    end_dt = datetime(end_d.year, end_d.month, end_d.day, 23, 59, 59, tzinfo=timezone.utc)

    has_batch_api = hasattr(data_adapter, "get_bars_batch") and (
        bool(getattr(data_adapter, "has_credentials", lambda: False)())
        or getattr(data_adapter, "bar_cache", None) is not None
    )
    if has_batch_api:
        batch = data_adapter.get_bars_batch(  # type: ignore[attr-defined]
            all_syms,
            timeframe="1d",
            days=2600,
            start_dt=start_dt,
            end_dt=end_dt,
        )
        if batch:
            return batch
    return {s: data_adapter.get_bars(s, timeframe="1d", days=2600) for s in all_syms}


def _summarize_result(res: BacktestResult, include_xray: bool = True) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "tier_key": res.tier_key,
        "tier_label": res.tier_label,
        "account_mode": res.account_mode,
        "realized_friction_multiplier": res.realized_friction_multiplier,
        "period_start": res.period_start,
        "period_end": res.period_end,
        "green_bars": res.green_bars,
        "rest_bars": res.rest_bars,
        "initial_equity_usd": res.initial_equity_usd,
        "final_equity_usd": res.final_equity_usd,
        "net_return_pct": res.net_return_pct,
        "gross_pnl_usd": res.gross_pnl_usd,
        "total_fees_usd": res.total_fees_usd,
        "net_pnl_usd": res.net_pnl_usd,
        "sweep_carry_usd": res.sweep_carry_usd,
        "fee_drag_of_gross_pct": res.fee_drag_of_gross_pct,
        "total_closed_trades": res.total_closed_trades,
        "win_rate_pct": res.win_rate_pct,
        "avg_r_multiple": res.avg_r_multiple,
        "profit_factor": res.profit_factor,
        "max_drawdown_pct": res.max_drawdown_pct,
    }
    if include_xray:
        out["risk_xray"] = build_risk_xray(res)
    return out


def run_walk_forward_suite(
    settings: AppSettings,
    data_adapter: MarketDataAdapter,
    tiers: Sequence[str] = ("tier_25k",),
    modes: Sequence[str] = ("MARGIN", "CASH"),
    pit_filter: Optional[PointInTimeUniverseFilter] = None,
    earnings_store: Optional[HistoricalEarningsStore] = None,
    include_stress_2x: bool = True,
    preloaded_batch_1d: Optional[Dict[str, List[Bar]]] = None,
    symbols: Optional[List[str]] = None,
    allowed_setups: Optional[Collection[SetupType | str]] = None,
    use_adaptive_vol: bool = False,
    use_adaptive_chandelier: bool = False,
    fee_model: Optional[FeeModelProtocol] = None,
    full_window: Tuple[str, str, str] = FULL_CYCLE_WINDOW,
    regime_windows: Sequence[Tuple[str, str, str]] = REGIME_WINDOWS,
    walk_forward_folds: Sequence[Tuple[str, str, str]] = WALK_FORWARD_FOLDS,
) -> Dict[str, Any]:
    """
    Runs the full multi-cycle validation suite (full cycle + 4 regime windows + 3 walk-forward folds)
    under `SchwabZeroFeeModel` across each `(tier, account_mode)` with optional isolated `2x` friction stress.
    Never mutates `settings`.
    """
    eff_fee_model = fee_model or SchwabZeroFeeModel()
    batch_1d = (
        preloaded_batch_1d
        if preloaded_batch_1d is not None
        else preload_walk_forward_batch_1d(
            settings, data_adapter, pit_filter=pit_filter, symbols=symbols
        )
    )
    engine = BacktestEngine(settings, data_adapter, fee_model=eff_fee_model)
    multipliers = (1.0, 2.0) if include_stress_2x else (1.0,)

    def _run_window(
        tier_k: str, acct_m: str, start_s: str, end_s: str
    ) -> Dict[str, Dict[str, Any]]:
        win_out: Dict[str, Dict[str, Any]] = {}
        for mult in multipliers:
            key = "2x" if mult >= 1.99 else "1x"
            res = engine.run_swing(
                tier_key=tier_k,
                symbols=symbols,
                start_date=start_s,
                end_date=end_s,
                pit_filter=pit_filter,
                clock_mode="1d",
                earnings_events=earnings_store,
                allowed_setups=allowed_setups,
                use_adaptive_vol=use_adaptive_vol,
                use_adaptive_chandelier=use_adaptive_chandelier,
                account_mode=acct_m,
                realized_friction_multiplier=mult,
                preloaded_batch_1d=batch_1d,
            )
            win_out[key] = _summarize_result(res, include_xray=True)
        return win_out

    clean_modes = [m.strip().upper() for m in modes if m and m.strip()]
    runs: Dict[str, Dict[str, Any]] = {}
    for tier_k in tiers:
        for acct_m in clean_modes:
            run_key = f"{tier_k}__{acct_m}"
            full_res = _run_window(tier_k, acct_m, full_window[1], full_window[2])
            reg_res = {
                w_name: _run_window(tier_k, acct_m, w_start, w_end)
                for w_name, w_start, w_end in regime_windows
            }
            fold_res = {
                f_name: _run_window(tier_k, acct_m, f_start, f_end)
                for f_name, f_start, f_end in walk_forward_folds
            }
            runs[run_key] = {
                "tier_key": tier_k,
                "account_mode": acct_m,
                "full_cycle": full_res,
                "regimes": reg_res,
                "walk_forward_folds": fold_res,
            }

    return {
        "tiers": list(tiers),
        "modes": clean_modes,
        "include_stress_2x": bool(include_stress_2x),
        "windows": {
            "full_cycle": {
                "name": full_window[0],
                "start_date": full_window[1],
                "end_date": full_window[2],
            },
            "regimes": [
                {"name": n, "start_date": s, "end_date": e} for n, s, e in regime_windows
            ],
            "walk_forward_folds": [
                {"name": n, "start_date": s, "end_date": e} for n, s, e in walk_forward_folds
            ],
        },
        "runs": runs,
    }


def _regime_passes_g8(
    cand_metrics: Mapping[str, Any], base_metrics: Mapping[str, Any]
) -> bool:
    """
    Exact R7/R8 per-regime adoption bar:
      - Degenerate / low-trade window (`trades < 5` or capped `PF >= 9.9`):
        passes iff `(delta_maxdd <= -2.0 and cand_net_ret >= base_net_ret)`
        or `(cand_net_ret - base_net_ret >= 1.0 and delta_maxdd <= 0.5)`.
      - Normal window:
        passes iff `(delta_pf >= 0.05)` or `(delta_maxdd <= -2.0 and delta_pf >= 0.0)`.
    """
    cand_trades = int(cand_metrics.get("total_closed_trades", 0))
    base_trades = int(base_metrics.get("total_closed_trades", 0))
    cand_pf = float(cand_metrics.get("profit_factor", 0.0))
    base_pf = float(base_metrics.get("profit_factor", 0.0))
    cand_dd = float(cand_metrics.get("max_drawdown_pct", 0.0))
    base_dd = float(base_metrics.get("max_drawdown_pct", 0.0))
    cand_net_ret = float(cand_metrics.get("net_return_pct", 0.0))
    base_net_ret = float(base_metrics.get("net_return_pct", 0.0))

    delta_pf = round(cand_pf - base_pf, 6)
    delta_maxdd = round(cand_dd - base_dd, 6)
    delta_ret = round(cand_net_ret - base_net_ret, 6)

    if cand_trades < 5 or base_trades < 5 or cand_pf >= 9.9 or base_pf >= 9.9:
        return (delta_maxdd <= -2.0 and delta_ret >= 0.0) or (
            delta_ret >= 1.0 and delta_maxdd <= 0.5
        )
    return (delta_pf >= 0.05) or (delta_maxdd <= -2.0 and delta_pf >= 0.0)


def _full_cycle_non_degraded(
    cand_full: Mapping[str, Any], base_full: Mapping[str, Any]
) -> bool:
    full_delta_pf = round(
        float(cand_full.get("profit_factor", 0.0)) - float(base_full.get("profit_factor", 0.0)),
        6,
    )
    full_delta_maxdd = round(
        float(cand_full.get("max_drawdown_pct", 0.0)) - float(base_full.get("max_drawdown_pct", 0.0)),
        6,
    )
    return (full_delta_pf >= 0.0) or (full_delta_maxdd <= -2.0 and full_delta_pf >= -0.02)


def run_g8_setup_ablation(
    settings: AppSettings,
    data_adapter: MarketDataAdapter,
    tier_key: str = "tier_25k",
    account_mode: str = "MARGIN",
    pit_filter: Optional[PointInTimeUniverseFilter] = None,
    earnings_store: Optional[HistoricalEarningsStore] = None,
    preloaded_batch_1d: Optional[Dict[str, List[Bar]]] = None,
    symbols: Optional[List[str]] = None,
    fee_model: Optional[FeeModelProtocol] = None,
) -> Dict[str, Any]:
    """
    G8 Multi-Cycle Setup Subtraction Ablation across 2021-2026:
      1. Benchmarks every active setup in `SWING_SETUPS` individually, in minimal pairs (when >= 2),
         and combined (`all_4_combined` key preserved for CLI/report compatibility).
         Post-G8 empirical pruning leaves `ACTIVE_SWING_SETUPS = (SetupType.DONCHIAN_20D_RS,)` as
         the sole production anchor.
      2. Locks mandatory anchor = highest full-cycle PF single setup with `trades >= 10` and `PF > 1.0`
         (tie-break: lower MaxDD; fallback: highest PF with `trades > 0`).
      3. Greedy marginal addition over remaining setups: retains an extra setup only if it passes
         `_regime_passes_g8` in >= 3 of 4 regime windows AND full-cycle metrics are non-degraded.
    """
    eff_fee_model = fee_model or SchwabZeroFeeModel()
    acct_mode = account_mode.strip().upper()
    batch_1d = (
        preloaded_batch_1d
        if preloaded_batch_1d is not None
        else preload_walk_forward_batch_1d(
            settings, data_adapter, pit_filter=pit_filter, symbols=symbols
        )
    )
    engine = BacktestEngine(settings, data_adapter, fee_model=eff_fee_model)
    eval_cache: Dict[frozenset[SetupType], Dict[str, Any]] = {}

    def _eval_subset(subset: Collection[SetupType]) -> Dict[str, Any]:
        key = frozenset(subset)
        if key in eval_cache:
            return eval_cache[key]
        full_r = engine.run_swing(
            tier_key=tier_key,
            symbols=symbols,
            start_date=FULL_CYCLE_WINDOW[1],
            end_date=FULL_CYCLE_WINDOW[2],
            pit_filter=pit_filter,
            clock_mode="1d",
            earnings_events=earnings_store,
            allowed_setups=key,
            account_mode=acct_mode,
            realized_friction_multiplier=1.0,
            preloaded_batch_1d=batch_1d,
        )
        reg_map: Dict[str, Dict[str, Any]] = {}
        for w_name, w_start, w_end in REGIME_WINDOWS:
            wr = engine.run_swing(
                tier_key=tier_key,
                symbols=symbols,
                start_date=w_start,
                end_date=w_end,
                pit_filter=pit_filter,
                clock_mode="1d",
                earnings_events=earnings_store,
                allowed_setups=key,
                account_mode=acct_mode,
                realized_friction_multiplier=1.0,
                preloaded_batch_1d=batch_1d,
            )
            reg_map[w_name] = _summarize_result(wr, include_xray=False)
        payload = {
            "setups": sorted(s.value for s in key),
            "full_cycle": _summarize_result(full_r, include_xray=False),
            "regimes": reg_map,
        }
        eval_cache[key] = payload
        return payload

    single_setups: Dict[str, Dict[str, Any]] = {
        s.value: _eval_subset([s]) for s in SWING_SETUPS
    }
    minimal_pairs: Dict[str, Dict[str, Any]] = {
        f"{a.value}+{b.value}": _eval_subset([a, b])
        for a, b in itertools.combinations(SWING_SETUPS, 2)
    }
    all_4_combined = _eval_subset(SWING_SETUPS)

    def _anchor_sort_key(s: SetupType) -> Tuple[float, float, float, str]:
        f = single_setups[s.value]["full_cycle"]
        return (
            -float(f["profit_factor"]),
            float(f["max_drawdown_pct"]),
            -float(f["net_return_pct"]),
            s.value,
        )

    eligible_anchors = [
        s
        for s in SWING_SETUPS
        if int(single_setups[s.value]["full_cycle"]["total_closed_trades"]) >= 10
        and float(single_setups[s.value]["full_cycle"]["profit_factor"]) > 1.0
    ]
    if eligible_anchors:
        anchor_setup = sorted(eligible_anchors, key=_anchor_sort_key)[0]
    else:
        with_trades = [
            s
            for s in SWING_SETUPS
            if int(single_setups[s.value]["full_cycle"]["total_closed_trades"]) > 0
        ]
        anchor_setup = (
            sorted(with_trades, key=_anchor_sort_key)[0]
            if with_trades
            else SWING_SETUPS[0]
        )

    retained: List[SetupType] = [anchor_setup]
    remaining: List[SetupType] = [s for s in SWING_SETUPS if s != anchor_setup]
    marginal_steps: List[Dict[str, Any]] = []

    step_num = 0
    while remaining:
        step_num += 1
        base_eval = _eval_subset(retained)
        candidates_report: List[Dict[str, Any]] = []
        admitted_cands: List[Tuple[SetupType, Dict[str, Any]]] = []

        for cand in remaining:
            cand_eval = _eval_subset([*retained, cand])
            regime_passes = {
                w_name: _regime_passes_g8(
                    cand_eval["regimes"][w_name], base_eval["regimes"][w_name]
                )
                for w_name, _, _ in REGIME_WINDOWS
            }
            passed_cnt = sum(1 for ok in regime_passes.values() if ok)
            full_ok = _full_cycle_non_degraded(
                cand_eval["full_cycle"], base_eval["full_cycle"]
            )
            delta_pf = round(
                float(cand_eval["full_cycle"]["profit_factor"])
                - float(base_eval["full_cycle"]["profit_factor"]),
                4,
            )
            delta_dd = round(
                float(cand_eval["full_cycle"]["max_drawdown_pct"])
                - float(base_eval["full_cycle"]["max_drawdown_pct"]),
                4,
            )
            delta_ret = round(
                float(cand_eval["full_cycle"]["net_return_pct"])
                - float(base_eval["full_cycle"]["net_return_pct"]),
                4,
            )
            admitted = (passed_cnt >= 3) and full_ok
            rec = {
                "candidate_setup": cand.value,
                "base_setups": [s.value for s in retained],
                "regime_passes": regime_passes,
                "regimes_passed_count": passed_cnt,
                "full_cycle_non_degraded": full_ok,
                "full_delta_pf": delta_pf,
                "full_delta_maxdd_pct": delta_dd,
                "full_delta_net_ret_pct": delta_ret,
                "admitted": admitted,
                "full_cycle": cand_eval["full_cycle"],
            }
            candidates_report.append(rec)
            if admitted:
                admitted_cands.append((cand, rec))

        if admitted_cands:
            admitted_cands.sort(
                key=lambda item: (
                    -int(item[1]["regimes_passed_count"]),
                    -float(item[1]["full_delta_pf"]),
                    float(item[1]["full_delta_maxdd_pct"]),
                    item[0].value,
                )
            )
            chosen_setup, chosen_rec = admitted_cands[0]
            retained.append(chosen_setup)
            remaining.remove(chosen_setup)
            marginal_steps.append(
                {
                    "step": step_num,
                    "selected_setup": chosen_setup.value,
                    "decision": "ADMIT",
                    "candidates": candidates_report,
                    "selected_metrics": chosen_rec["full_cycle"],
                }
            )
        else:
            marginal_steps.append(
                {
                    "step": step_num,
                    "selected_setup": None,
                    "decision": "STOP",
                    "candidates": candidates_report,
                }
            )
            break

    pruned_setups = [s.value for s in SWING_SETUPS if s not in retained]
    return {
        "tier_key": tier_key,
        "account_mode": acct_mode,
        "single_setups": single_setups,
        "minimal_pairs": minimal_pairs,
        "all_4_combined": all_4_combined,
        "anchor_setup": anchor_setup.value,
        "marginal_steps": marginal_steps,
        "retained_setups": [s.value for s in retained],
        "pruned_setups": pruned_setups,
        "retained_summary": _eval_subset(retained),
    }


def run_g8_challenger_gate(
    settings: AppSettings,
    data_adapter: MarketDataAdapter,
    allowed_setups: Optional[Collection[SetupType | str]] = None,
    tier_key: str = "tier_25k",
    account_mode: str = "MARGIN",
    pit_filter: Optional[PointInTimeUniverseFilter] = None,
    earnings_store: Optional[HistoricalEarningsStore] = None,
    preloaded_batch_1d: Optional[Dict[str, List[Bar]]] = None,
    cross_check_tiers: Sequence[str] = ("tier_3k", "tier_10k", "tier_100k"),
    symbols: Optional[List[str]] = None,
    fee_model: Optional[FeeModelProtocol] = None,
) -> Dict[str, Any]:
    """
    G8 Challenger vs Fixed Baseline Gate (`adaptive_vol`, `adaptive_chandelier`, `both`):
      Evaluates each challenger across full cycle + 4 regime windows on primary `(tier_25k, MARGIN)`
      plus cross-checks on `cross_check_tiers` and `CASH`, emitting explicit `ADOPT` / `REJECT`
      verdicts via the exact R8 bar (`>= 3` of 4 regimes + non-degraded full-cycle metrics).
    """
    eff_fee_model = fee_model or SchwabZeroFeeModel()
    primary_mode = account_mode.strip().upper()
    batch_1d = (
        preloaded_batch_1d
        if preloaded_batch_1d is not None
        else preload_walk_forward_batch_1d(
            settings, data_adapter, pit_filter=pit_filter, symbols=symbols
        )
    )
    engine = BacktestEngine(settings, data_adapter, fee_model=eff_fee_model)

    variant_flags: List[Tuple[str, bool, bool]] = [
        ("fixed_baseline", False, False),
        ("adaptive_vol", True, False),
        ("adaptive_chandelier", False, True),
        ("both", True, True),
    ]

    def _eval_tier_mode(tk: str, am: str) -> Dict[str, Any]:
        variants_out: Dict[str, Dict[str, Any]] = {}
        for v_name, flag_vol, flag_chand in variant_flags:
            full_r = engine.run_swing(
                tier_key=tk,
                symbols=symbols,
                start_date=FULL_CYCLE_WINDOW[1],
                end_date=FULL_CYCLE_WINDOW[2],
                pit_filter=pit_filter,
                clock_mode="1d",
                earnings_events=earnings_store,
                allowed_setups=allowed_setups,
                use_adaptive_vol=flag_vol,
                use_adaptive_chandelier=flag_chand,
                account_mode=am,
                realized_friction_multiplier=1.0,
                preloaded_batch_1d=batch_1d,
            )
            reg_map: Dict[str, Dict[str, Any]] = {}
            for w_name, w_start, w_end in REGIME_WINDOWS:
                wr = engine.run_swing(
                    tier_key=tk,
                    symbols=symbols,
                    start_date=w_start,
                    end_date=w_end,
                    pit_filter=pit_filter,
                    clock_mode="1d",
                    earnings_events=earnings_store,
                    allowed_setups=allowed_setups,
                    use_adaptive_vol=flag_vol,
                    use_adaptive_chandelier=flag_chand,
                    account_mode=am,
                    realized_friction_multiplier=1.0,
                    preloaded_batch_1d=batch_1d,
                )
                reg_map[w_name] = _summarize_result(wr, include_xray=False)
            variants_out[v_name] = {
                "use_adaptive_vol": flag_vol,
                "use_adaptive_chandelier": flag_chand,
                "full_cycle": _summarize_result(full_r, include_xray=False),
                "regimes": reg_map,
            }

        base = variants_out["fixed_baseline"]
        verdicts: Dict[str, Dict[str, Any]] = {}
        for ch_name in ("adaptive_vol", "adaptive_chandelier", "both"):
            ch = variants_out[ch_name]
            regime_passes = {
                w_name: _regime_passes_g8(
                    ch["regimes"][w_name], base["regimes"][w_name]
                )
                for w_name, _, _ in REGIME_WINDOWS
            }
            passed_cnt = sum(1 for ok in regime_passes.values() if ok)
            full_ok = _full_cycle_non_degraded(ch["full_cycle"], base["full_cycle"])
            verdict = "ADOPT" if (passed_cnt >= 3 and full_ok) else "REJECT"
            verdicts[ch_name] = {
                "verdict": verdict,
                "regime_passes": regime_passes,
                "regimes_passed_count": passed_cnt,
                "full_cycle_non_degraded": full_ok,
                "full_delta_pf": round(
                    float(ch["full_cycle"]["profit_factor"])
                    - float(base["full_cycle"]["profit_factor"]),
                    4,
                ),
                "full_delta_maxdd_pct": round(
                    float(ch["full_cycle"]["max_drawdown_pct"])
                    - float(base["full_cycle"]["max_drawdown_pct"]),
                    4,
                ),
                "full_delta_net_ret_pct": round(
                    float(ch["full_cycle"]["net_return_pct"])
                    - float(base["full_cycle"]["net_return_pct"]),
                    4,
                ),
            }
        return {"tier_key": tk, "account_mode": am, "variants": variants_out, "verdicts": verdicts}

    primary_eval = _eval_tier_mode(tier_key, primary_mode)
    cross_checks: Dict[str, Dict[str, Any]] = {}
    for ct in cross_check_tiers:
        if ct == tier_key:
            continue
        cross_checks[f"{ct}__{primary_mode}"] = _eval_tier_mode(ct, primary_mode)

    alt_mode = "CASH" if primary_mode != "CASH" else "MARGIN"
    cross_checks[f"{tier_key}__{alt_mode}"] = _eval_tier_mode(tier_key, alt_mode)

    allowed_list = (
        sorted(s.value if isinstance(s, SetupType) else str(s).strip().upper() for s in allowed_setups)
        if allowed_setups is not None
        else [s.value for s in SWING_SETUPS]
    )
    return {
        "primary_tier": tier_key,
        "primary_mode": primary_mode,
        "allowed_setups": allowed_list,
        "variants": primary_eval["variants"],
        "verdicts": primary_eval["verdicts"],
        "cross_checks": cross_checks,
    }
