from __future__ import annotations

import logging
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from zy_quant.backtest.engine import BacktestEngine
from zy_quant.config import AppSettings, compute_config_signature
from zy_quant.fees import build_fee_model_for_provider
from zy_quant.gateway.factory import create_broker_gateway
from zy_quant.intel.market_hours import (
    ET_TZ,
    get_us_market_session,
    next_scheduled_daemon_wake,
)
from zy_quant.intel.watchlist_scorer import SwingWatchlistScorer
from zy_quant.runtime.daemon import TradingDaemon
from zy_quant.services.analytics import HistoryQueryService, PortfolioAnalyticsService
from zy_quant.services.log_stream import OvernightLogTailer, RingBufferLogHandler
from zy_quant.storage.state_store import StateStore
from zy_quant.strategy.signals_swing import DailySwingSignalEngine


def compute_daemon_telemetry(
    store: StateStore, now_utc: Optional[datetime] = None
) -> Dict[str, Any]:
    """
    Derives read-only daemon telemetry (`ACTIVE | SCHEDULED_STANDBY | STOPPED | STALE`),
    today's `daily_pipeline_runs` progress, and next `ET_TZ` scheduled launchd wake from SQLite.
    """
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    hb = store.get_flag("daemon_heartbeat")
    today_iso = now.astimezone(ET_TZ).date().isoformat()
    pipeline_runs = store.list_pipeline_runs(trading_date_iso=today_iso, limit=20)
    next_wake = next_scheduled_daemon_wake(now)

    daemon_status = "SCHEDULED_STANDBY"
    if isinstance(hb, dict) and hb:
        raw_state = str(
            hb.get("state") or ("ACTIVE" if hb.get("alive") else "STOPPED")
        ).strip().upper()
        if raw_state == "ACTIVE":
            ts_raw = hb.get("timestamp")
            ts_dt: Optional[datetime] = None
            if ts_raw:
                try:
                    ts_dt = datetime.fromisoformat(str(ts_raw))
                    if ts_dt.tzinfo is None:
                        ts_dt = ts_dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    ts_dt = None
            sleep_m_raw = hb.get("next_sleep_minutes")
            try:
                sleep_m = float(sleep_m_raw) if sleep_m_raw is not None else 5.0
            except (TypeError, ValueError):
                sleep_m = 5.0
            stale_limit_sec = max(180.0, sleep_m * 60.0 + 120.0)
            if ts_dt is not None and (now - ts_dt).total_seconds() <= stale_limit_sec:
                daemon_status = "ACTIVE"
            else:
                daemon_status = "STALE"
        elif raw_state == "SCHEDULED_STANDBY":
            daemon_status = "SCHEDULED_STANDBY"
        elif raw_state == "STOPPED":
            daemon_status = "STOPPED"
        else:
            daemon_status = "STALE"

    return {
        "daemon_status": daemon_status,
        "daemon_running": daemon_status == "ACTIVE",
        "daemon_heartbeat": hb,
        "daily_pipeline_runs": pipeline_runs,
        "next_scheduled_wake": next_wake,
    }


class ControlCenterApplication:
    """
    Strict passive-observer Web Control Center (`com.zyquant.web`):
      - Never registers broker order callbacks, reconciles orders/positions, or runs
        an in-process trading scheduler loop.
      - Tails `logs/overnight.log` owned by headless `com.zyquant.daemon`.
      - Memoizes config reloads on `(st_mtime_ns, st_size)` under `_cfg_lock` and
        caches `gateway.get_broker_status()` for 30 seconds.
    """

    BROKER_STATUS_TTL_SEC = 30.0

    def __init__(self, settings: Optional[AppSettings] = None) -> None:
        self.settings = settings or AppSettings.load()
        self.log_buffer = RingBufferLogHandler(capacity=400)
        self._configure_logging()
        self.log_tailer = OvernightLogTailer(
            self.settings.root_dir / "logs" / "overnight.log", self.log_buffer
        )

        self.store = StateStore(self.settings.resolve_db_path())
        self.daemon = TradingDaemon(
            settings=self.settings, store=self.store, passive_observer=True
        )
        self.portfolio_svc = PortfolioAnalyticsService(self.settings, self.store)
        self.history_svc = HistoryQueryService(self.store)

        self._cfg_lock = threading.RLock()
        self._cfg_signature = compute_config_signature(
            self.settings.root_dir,
            getattr(self.settings.watchlist_cfg, "universe_file", None),
        )
        self._broker_status_lock = threading.Lock()
        self._broker_status_cache: Optional[Dict[str, Any]] = None
        self._broker_status_cached_at: float = 0.0

        self.logger = logging.getLogger("zy_quant.server")
        self.logger.info(
            "zy-quant Web initialized in passive-observer mode (profile=%s, broker=%s, env=%s)",
            self.settings.active_tier_key,
            self.settings.runtime_cfg.broker_provider,
            self.daemon.gateway.trd_env_name,
        )

    def _configure_logging(self) -> None:
        log_dir = self.settings.root_dir / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        root_logger = logging.getLogger()
        root_logger.setLevel(logging.INFO)
        logging.getLogger("httpx").setLevel(logging.WARNING)
        logging.getLogger("httpcore").setLevel(logging.WARNING)

        # Single-rotator ownership: Web NEVER attaches RotatingFileHandler on logs/overnight.log
        if not any(isinstance(h, RingBufferLogHandler) for h in root_logger.handlers):
            root_logger.addHandler(self.log_buffer)

    def invalidate_broker_status_cache(self) -> None:
        with self._broker_status_lock:
            self._broker_status_cache = None
            self._broker_status_cached_at = 0.0

    def get_cached_broker_status(self, force_refresh: bool = False) -> Dict[str, Any]:
        now_mono = time.monotonic()
        with self._broker_status_lock:
            if (
                not force_refresh
                and self._broker_status_cache is not None
                and (now_mono - self._broker_status_cached_at) < self.BROKER_STATUS_TTL_SEC
            ):
                return dict(self._broker_status_cache)

        fresh = self.daemon.gateway.get_broker_status()
        with self._broker_status_lock:
            self._broker_status_cache = dict(fresh)
            self._broker_status_cached_at = time.monotonic()
            return dict(self._broker_status_cache)

    def refresh_config_if_needed(self) -> bool:
        """
        Thread-safe `(st_mtime_ns, st_size)` memoized config reload for Web passive observer.
        Never registers broker order callbacks or calls `startup_reconcile()`.
        """
        with self._cfg_lock:
            cfg_dir = self.settings.root_dir / "config"
            if not (cfg_dir / "settings.json").exists() or not (cfg_dir / "strategy.yaml").exists():
                return False
            new_sig = compute_config_signature(
                self.settings.root_dir,
                getattr(self.settings.watchlist_cfg, "universe_file", None),
            )
            if new_sig == self._cfg_signature:
                return False

            fresh = AppSettings.load(self.settings.root_dir)
            fresh_sig = compute_config_signature(
                fresh.root_dir,
                getattr(fresh.watchlist_cfg, "universe_file", None),
            )
            old_cfg = self.settings.runtime_cfg
            new_cfg = fresh.runtime_cfg
            old_env = self.settings.effective_trd_env
            new_env = fresh.effective_trd_env
            old_db_path = self.settings.resolve_db_path()
            new_db_path = fresh.resolve_db_path()

            self.settings = fresh
            self.daemon.settings = fresh
            self.daemon._cfg_signature = fresh_sig
            self.daemon.fee_model = build_fee_model_for_provider(new_cfg.broker_provider)
            self.daemon.exit_engine.fee_model = self.daemon.fee_model
            self.daemon.watchlist_scorer.cfg = fresh.watchlist_cfg
            self.daemon.exit_engine.cfg = fresh.strategy_cfg.exit_models
            self.daemon.risk_gate.daemon_cfg = fresh.strategy_cfg.daemon
            self.daemon.swing_pipeline.swing_engine = DailySwingSignalEngine(
                entry_cfg=fresh.strategy_cfg.entry,
                regime_cfg=fresh.strategy_cfg.regime,
                swing_cfg=fresh.strategy_cfg.swing,
            )
            self.daemon.swing_pipeline.swing_scorer = SwingWatchlistScorer(
                cfg=fresh.watchlist_cfg,
                swing_cfg=fresh.strategy_cfg.swing,
            )
            self.portfolio_svc.settings = fresh

            if hasattr(self.daemon.market_data, "api_key"):
                apca = fresh.runtime_cfg.alpaca
                self.daemon.market_data.enabled = apca.enabled  # type: ignore[attr-defined]
                self.daemon.market_data.api_key = (apca.api_key or "").strip()  # type: ignore[attr-defined]
                self.daemon.market_data.secret_key = (apca.secret_key or "").strip()  # type: ignore[attr-defined]
                self.daemon.market_data.feed = (apca.feed or "iex").strip().lower()  # type: ignore[attr-defined]

            if new_db_path != old_db_path:
                new_store = StateStore(new_db_path)
                self.store = new_store
                self.daemon.store = new_store
                self.daemon.risk_gate.store = new_store
                self.portfolio_svc.store = new_store
                self.history_svc.store = new_store
                self.logger.info("Switched active ledger database to %s", new_db_path.name)

            broker_changed = (
                new_cfg.broker_provider != old_cfg.broker_provider
                or new_env != old_env
                or new_cfg.account_mode != old_cfg.account_mode
                or new_cfg.schwab.model_dump() != old_cfg.schwab.model_dump()
                or new_cfg.alpaca.model_dump() != old_cfg.alpaca.model_dump()
                or new_cfg.alpaca_trading.model_dump() != old_cfg.alpaca_trading.model_dump()
            )
            if broker_changed:
                if hasattr(self.daemon.gateway, "close"):
                    self.daemon.gateway.close()
                self.daemon.gateway = create_broker_gateway(fresh)
                self.invalidate_broker_status_cache()
                self.logger.info(
                    "Hot-reloaded passive broker gateway (provider=%s, env=%s)",
                    new_cfg.broker_provider,
                    new_env,
                )

            self._cfg_signature = fresh_sig
            return True

    def get_sanitized_connection_status(
        self, raw_broker: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Returns broker connection health & data integrity alerts without exposing secrets."""
        raw = raw_broker if raw_broker is not None else self.get_cached_broker_status()
        connected = bool(raw.get("connected"))
        prov = str(raw.get("broker_provider") or self.settings.runtime_cfg.broker_provider or "schwab")
        prov_label = {
            "schwab": "Charles Schwab API",
            "alpaca_paper": "Alpaca Cloud Paper",
            "paper_local": "Local Paper Ledger",
        }.get(prov.lower(), prov)
        env_mode = str(raw.get("trd_env") or self.settings.effective_trd_env)
        is_simulated = env_mode != "REAL"
        acct = raw.get("account_summary") or {}
        tok_rem_h = raw.get("token_expires_in_hours")
        tok_warn = bool(raw.get("token_renewal_needed"))

        md_fb = getattr(self.daemon.market_data, "fallback", None)
        sub_fb = getattr(md_fb, "fallback", md_fb)
        used_synthetic = bool(getattr(sub_fb, "used_synthetic", False))
        used_yahoo = bool(getattr(sub_fb, "used_yahoo_fallback", False))

        fallback_alert = ""
        if not connected:
            if used_synthetic:
                fallback_alert = f"SYNTHETIC FAKE DATA ACTIVE — Results are artificial! Connect {prov_label} / Alpaca."
            elif used_yahoo:
                fallback_alert = f"LOCAL FALLBACK ACTIVE — {prov_label} disconnected; reading delayed Yahoo Finance data."
            else:
                fallback_alert = f"{prov_label} is not yet authenticated/connected."
        if tok_warn and tok_rem_h is not None:
            tok_msg = f"Schwab 7-day OAuth refresh token expires in {tok_rem_h:.1f}h — run `zy-quant auth schwab` soon."
            fallback_alert = f"{fallback_alert} | {tok_msg}".strip(" |")

        alpaca_ready = hasattr(self.daemon.market_data, "has_credentials") and bool(
            getattr(self.daemon.market_data, "has_credentials")()
        )
        if alpaca_ready and connected:
            feed_label = f"Alpaca 100-Stock Scan + {prov_label}"
        elif alpaca_ready:
            feed_label = f"Alpaca Market Data v2 ({prov_label} Offline)"
        elif connected:
            feed_label = f"{prov_label} Active"
        elif used_synthetic:
            feed_label = "Synthetic Fake Data"
        else:
            feed_label = "Fallback / Offline"

        return {
            "broker_provider": prov,
            "broker_label": prov_label,
            "account_mode": str(raw.get("account_mode") or self.settings.effective_account_mode),
            "token_expires_in_hours": tok_rem_h,
            "token_renewal_needed": tok_warn,
            "connected": connected,
            "alpaca_configured": alpaca_ready,
            "is_simulated": is_simulated,
            "execution_mode": "Paper Simulation" if is_simulated else "Live Execution",
            "data_feed": feed_label,
            "is_fallback_or_fake": (not connected and not alpaca_ready) or used_synthetic,
            "fallback_alert": (
                fallback_alert
                if (not alpaca_ready or tok_warn)
                else ("" if connected else f"{prov_label} offline — market scan active via Alpaca, live execution paused.")
            ),
            "linked_broker_equity_usd": 0.0 if is_simulated else round(float(acct.get("equity_usd", 0.0)), 2),
        }

    def get_git_revision(self) -> Dict[str, str]:
        """Reads active Git branch and short commit SHA from `.git` metadata (supports linked worktrees)."""
        git_entry = self.settings.root_dir / ".git"
        try:
            git_dir = git_entry
            if git_entry.is_file():
                raw_ptr = git_entry.read_text(encoding="utf-8").strip()
                if raw_ptr.startswith("gitdir:"):
                    ptr_path = Path(raw_ptr.split(":", 1)[1].strip())
                    git_dir = (
                        ptr_path
                        if ptr_path.is_absolute()
                        else (self.settings.root_dir / ptr_path).resolve()
                    )
            head_file = git_dir / "HEAD"
            if not head_file.exists():
                return {"branch": "unknown", "commit": ""}

            common_dir = git_dir
            commondir_file = git_dir / "commondir"
            if commondir_file.is_file():
                rel_common = Path(commondir_file.read_text(encoding="utf-8").strip())
                common_dir = (
                    rel_common
                    if rel_common.is_absolute()
                    else (git_dir / rel_common).resolve()
                )

            head_val = head_file.read_text(encoding="utf-8").strip()
            if head_val.startswith("ref: "):
                ref_rel = head_val[5:].strip()
                branch = ref_rel.replace("refs/heads/", "")
                for base_dir in (git_dir, common_dir):
                    ref_file = base_dir / ref_rel
                    if ref_file.is_file():
                        sha = ref_file.read_text(encoding="utf-8").strip()[:7]
                        return {"branch": branch, "commit": sha}
                for base_dir in (git_dir, common_dir):
                    packed = base_dir / "packed-refs"
                    if packed.is_file():
                        for line in packed.read_text(encoding="utf-8").splitlines():
                            if not line.startswith("#") and line.endswith(f" {ref_rel}"):
                                return {"branch": branch, "commit": line.split()[0][:7]}
                return {"branch": branch, "commit": ""}
            return {"branch": "detached", "commit": head_val[:7]}
        except Exception:
            return {"branch": "unknown", "commit": ""}

    def get_strategy_summary(self, mode_override: Optional[str] = None) -> Dict[str, Any]:
        eff_mode = (mode_override or self.settings.strategy_cfg.mode or "swing_1d").strip().lower()
        e = self.settings.strategy_cfg.entry
        x = self.settings.strategy_cfg.exit_models
        t = self.settings.active_tier_profile
        if eff_mode == "swing_1d":
            return {
                "profile": t.label,
                "mode": "swing_1d",
                "timeframe": "1d + 15:45 ET Causal Partial Bar",
                "entry_setups": [
                    "VCP 20d Pivot Breakout",
                    "Daily EMA21 Pullback",
                    "Donchian 20d RS Leader",
                    "PEAD T+1..T+5 Continuation",
                ],
                "initial_stop_rule": (
                    f"{x.initial_atr_1d_multiplier}x Wilder 1d ATR(14) "
                    f"(Max {x.swing_max_hard_stop_pct*100:.1f}%, Server GTC STOP)"
                ),
                "profit_protection": (
                    f"Breakeven @ +{x.breakeven_trigger_r}R -> Chandelier "
                    f"{x.chandelier_atr_1d_multiplier}x 1d ATR + BMO/AMC Earnings Cushion"
                ),
                "time_barrier": (
                    f"{x.time_stop_trading_days} trading days if < +0.25R "
                    f"(Heat <= {t.max_portfolio_heat_pct*100:.1f}%, Corr <= {t.max_pair_corr:.2f})"
                ),
                "min_expectancy": f"+{x.min_expectancy_r}R net of {self.settings.runtime_cfg.broker_provider} fees",
            }
        return {
            "profile": t.label,
            "mode": "intraday_15m",
            "timeframe": e.bar_timeframe,
            "entry_setups": ["VWAP Institutional Pullback", f"{e.opening_range_breakout.orb_minutes}m Opening Range Breakout"],
            "initial_stop_rule": f"{x.atr_stop_multiplier}x Wilder ATR({e.atr_period}) (Max {x.max_hard_stop_pct*100:.1f}%)",
            "profit_protection": f"Breakeven @ +{x.breakeven_trigger_r}R -> Chandelier {x.chandelier_atr_multiplier}x ATR Trail",
            "time_barrier": f"{x.time_stop_bars_15m} bars ({x.time_stop_bars_15m * 0.25:.1f}h) if < +{x.time_stop_min_progress_r}R",
            "min_expectancy": f"+{x.min_expectancy_r}R net of {self.settings.runtime_cfg.broker_provider} fees",
        }


ctx = ControlCenterApplication()
STATIC_DIR = Path(__file__).parent / "static"


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    # Web hosts strictly passive observation — zero in-process daemon scheduler loop!
    yield
    if hasattr(ctx.daemon.gateway, "close"):
        ctx.daemon.gateway.close()


app = FastAPI(title="zy-quant", version="0.2.0", lifespan=_lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class HaltRequest(BaseModel):
    halted: bool
    reason: str = "Operator kill-switch action"


class BacktestRequest(BaseModel):
    days: int = 30
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    symbols: Optional[List[str]] = None
    mode: Optional[str] = None
    clock_mode: str = "auto"


class DaemonToggleRequest(BaseModel):
    running: bool


@app.get("/")
@app.get("/history")
@app.get("/backtest")
def serve_spa() -> FileResponse:
    return FileResponse(
        STATIC_DIR / "index.html",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


@app.get("/api/dashboard")
@app.get("/api/overview")
def get_dashboard() -> Dict[str, Any]:
    ctx.refresh_config_if_needed()
    regime = ctx.store.get_flag("latest_regime") or {}
    raw_broker = ctx.get_cached_broker_status()
    live_snap = ctx.portfolio_svc.build_live_portfolio_snapshot(
        broker_summary=raw_broker.get("account_summary"),
        persist_curve=False,
    )
    now_utc = datetime.now(timezone.utc)
    session_status = asdict(get_us_market_session(now_utc))
    conn_status = ctx.get_sanitized_connection_status(raw_broker=raw_broker)
    telemetry = compute_daemon_telemetry(ctx.store, now_utc=now_utc)

    return {
        "server_time_utc": now_utc.strftime("%Y-%m-%d %H:%M:%S UTC"),
        "git_revision": ctx.get_git_revision(),
        "market_session": session_status,
        "connection": conn_status,
        "daemon_status": telemetry["daemon_status"],
        "daemon_running": telemetry["daemon_running"],
        "daemon_heartbeat": telemetry["daemon_heartbeat"],
        "daily_pipeline_runs": telemetry["daily_pipeline_runs"],
        "next_scheduled_wake": telemetry["next_scheduled_wake"],
        "halt_state": ctx.store.get_halt_state(),
        "regime": regime,
        "portfolio": live_snap["portfolio"],
        "sim_portfolio": live_snap["portfolio"],  # Compatibility alias
        "watchlist": live_snap["watchlist"],
        "positions": live_snap["positions"],
        "strategy_summary": ctx.get_strategy_summary(),
    }


@app.get("/api/history")
def get_trade_history(
    preset: str = Query(default="ALL"),
    start_date: Optional[str] = Query(default=None),
    end_date: Optional[str] = Query(default=None),
    symbol: Optional[str] = Query(default=None),
    exit_reason: Optional[str] = Query(default=None),
    limit: int = Query(default=300, ge=1, le=1000),
) -> Dict[str, Any]:
    return ctx.history_svc.query_history(
        preset=preset,
        start_date=start_date,
        end_date=end_date,
        symbol=symbol,
        exit_reason=exit_reason,
        limit=limit,
    )


@app.post("/api/backtest")
def run_strategy_backtest(req: BacktestRequest) -> Dict[str, Any]:
    ctx.refresh_config_if_needed()
    alpaca_ready = hasattr(ctx.daemon.market_data, "has_credentials") and bool(
        getattr(ctx.daemon.market_data, "has_credentials")()
    )
    has_cached_bars = (
        ctx.daemon.bar_cache is not None
        and ctx.daemon.bar_cache.stats().get("total_bars", 0) > 0
    )
    max_days = 2500 if (alpaca_ready or has_cached_bars) else 58
    engine = BacktestEngine(ctx.settings, ctx.daemon.market_data)
    result = engine.run(
        tier_key=ctx.settings.active_tier_key,
        symbols=req.symbols,
        days=max(7, min(max_days, req.days)),
        start_date=req.start_date,
        end_date=req.end_date,
        mode=req.mode,
        clock_mode=req.clock_mode,
    )
    ctx.logger.info(
        "Backtest completed (%s -> %s): Net=%+.2f%%, Trades=%d, Fees=$%.2f",
        result.period_start or f"{req.days}d",
        result.period_end or "now",
        result.net_return_pct,
        result.total_closed_trades,
        result.total_fees_usd,
    )
    out = asdict(result)
    eff_bt_mode = "intraday_15m" if result.clock_mode == "intraday_15m" else "swing_1d"
    out["strategy_summary"] = ctx.get_strategy_summary(mode_override=eff_bt_mode)
    return out


@app.get("/api/logs")
def get_backend_logs(
    since_id: int = Query(default=0, ge=0),
    level: Optional[str] = Query(default=None),
    limit: int = Query(default=150, ge=1, le=400),
) -> Dict[str, Any]:
    ctx.log_tailer.poll()
    entries = ctx.log_buffer.query(since_id=since_id, level=level, limit=limit)
    return {
        "logs": entries,
        "latest_id": ctx.log_buffer.latest_id,
    }


@app.post("/api/scan")
def trigger_manual_scan() -> Dict[str, Any]:
    ctx.refresh_config_if_needed()
    cycle = ctx.daemon.swing_pipeline.run_readonly_scan(
        check_edgar=False,
        reconcile_orders=False,
    )
    ctx.logger.info(
        "Read-only market scan completed: phase=%s, regime=%s, persisted=%s",
        cycle.get("phase", "MANUAL"),
        cycle.get("regime", "OK"),
        cycle.get("watchlist_refreshed", False),
    )
    return {"cycle": cycle}


@app.post("/api/daemon/toggle")
async def toggle_daemon(req: DaemonToggleRequest) -> Dict[str, Any]:
    _ = req
    raise HTTPException(
        status_code=409,
        detail=(
            "In-process Web daemon loop is disabled by single-writer architecture; "
            "scheduled trading runs exclusively in com.zyquant.daemon."
        ),
    )


@app.post("/api/halt")
def toggle_kill_switch(req: HaltRequest) -> Dict[str, Any]:
    ctx.store.set_halted(req.halted, req.reason if req.halted else "")
    ctx.logger.warning("Kill-Switch toggled: halted=%s (%s)", req.halted, req.reason)
    return ctx.store.get_halt_state()
