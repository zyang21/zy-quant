from __future__ import annotations

import json
import logging
import os
import plistlib
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
import pytest
from fastapi.testclient import TestClient

from zy_quant.cli import build_parser, configure_daemon_file_logging
from zy_quant.config import AppSettings, SchwabConnectionConfig, WebServerConfig
from zy_quant.gateway.base import MarketDataAdapter
from zy_quant.gateway.schwab_adapter import SchwabGatewayAdapter
from zy_quant.intel.earnings_calendar import EarningsCalendarFeed
from zy_quant.intel.market_hours import (
    ET_TZ,
    daily_bar_session_date,
    evaluate_pre_wake_gate,
    evaluate_scheduled_auto_exit_window,
    is_trading_day,
    next_scheduled_daemon_wake,
)
from zy_quant.models import (
    Bar,
    CapitalFlowSnapshot,
    EarningsEvent,
    OpenPosition,
    OrderSide,
    OrderStatus,
    QuoteSnapshot,
)
from zy_quant.runtime.daemon import TradingDaemon
from zy_quant.runtime.pipeline import PipelinePhase
from zy_quant.services.log_stream import (
    OvernightLogTailer,
    RingBufferLogHandler,
    mask_sensitive_log_text,
)
from zy_quant.storage.bar_cache import HistoricalBarCache
from zy_quant.storage.state_store import StateStore
import zy_quant.web.app  # noqa: F401
from zy_quant.web.app import ControlCenterApplication, app, compute_daemon_telemetry

web_app_mod = sys.modules["zy_quant.web.app"]

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_isolated_settings(tmp_path: Path, overrides: Optional[Dict[str, Any]] = None) -> AppSettings:
    cfg_dir = tmp_path / "config"
    if not cfg_dir.exists():
        shutil.copytree(REPO_ROOT / "config", cfg_dir)
    local_cfg: Dict[str, Any] = {
        "trd_env": "SIMULATE",
        "broker_provider": "paper_local",
        "account_mode": "MARGIN",
        "account_tier": "tier_3k",
        "alpaca": {"enabled": False, "api_key": "", "secret_key": ""},
    }
    if overrides:
        for k, v in overrides.items():
            if isinstance(v, dict) and isinstance(local_cfg.get(k), dict):
                local_cfg[k].update(v)
            else:
                local_cfg[k] = v
    (cfg_dir / "settings.local.json").write_text(json.dumps(local_cfg, indent=2), encoding="utf-8")
    return AppSettings.load(tmp_path)


def _make_synthetic_daily_series(
    symbols: List[str],
    end_date: date,
    num_days: int = 270,
    bull_mode: bool = True,
    poison_end_day_close: Optional[float] = None,
) -> Dict[str, List[Bar]]:
    days: List[date] = []
    cur = end_date
    while len(days) < num_days:
        if is_trading_day(cur):
            days.append(cur)
        cur -= timedelta(days=1)
    days.reverse()

    out: Dict[str, List[Bar]] = {}
    for sym in symbols:
        is_sweep = sym == "SGOV"
        base = 100.0 if is_sweep else (450.0 if sym in ("QQQ", "SPY") else 180.0)
        bars: List[Bar] = []
        for idx, d in enumerate(days):
            ts = datetime(d.year, d.month, d.day, 5, 0, tzinfo=timezone.utc)
            if is_sweep:
                px = base + 0.015 * idx
            elif bull_mode:
                px = base * (1.0 + 0.0012 * idx)
            else:
                px = base * (1.0 - 0.0015 * idx)
            hi = px * 1.008
            lo = px * 0.992
            cl = px
            vol = 5_000_000.0
            if poison_end_day_close is not None and d == end_date:
                lo = min(lo, poison_end_day_close)
                cl = poison_end_day_close
                vol = 999_999_999.0
            bars.append(Bar(sym, ts, px * 0.998, hi, lo, cl, vol))
        out[sym] = bars
    return out


class _MockMarketData(MarketDataAdapter):
    def __init__(
        self,
        daily_map: Dict[str, List[Bar]],
        bars_15m_map: Optional[Dict[str, List[Bar]]] = None,
        alpaca_creds: bool = False,
    ) -> None:
        self.daily_map = daily_map
        self.bars_15m_map = bars_15m_map or {}
        self._alpaca_creds = alpaca_creds
        self.bar_cache = None

    def has_credentials(self) -> bool:
        return self._alpaca_creds

    def get_quote(self, symbol: str) -> Optional[QuoteSnapshot]:
        bars = self.daily_map.get(symbol.upper(), [])
        if not bars:
            return None
        b = bars[-1]
        return QuoteSnapshot(
            symbol=symbol.upper(),
            last_price=b.close,
            bid=b.close * 0.9995,
            ask=b.close * 1.0005,
            avg_daily_dollar_vol=b.close * b.volume,
            timestamp=b.timestamp,
        )

    def get_bars(self, symbol: str, timeframe: str = "15m", days: int = 5) -> List[Bar]:
        sym = symbol.upper()
        if timeframe == "1d":
            return list(self.daily_map.get(sym, []))[-days:]
        return list(self.bars_15m_map.get(sym, []))

    def get_bars_batch(
        self, symbols: List[str], timeframe: str = "1d", days: int = 260
    ) -> Dict[str, List[Bar]]:
        return {s.upper(): self.get_bars(s, timeframe=timeframe, days=days) for s in symbols}

    def get_vix_level(self) -> float:
        return 16.0

    def get_capital_flow(self, symbol: str) -> CapitalFlowSnapshot:
        return CapitalFlowSnapshot(
            symbol=symbol.upper(),
            super_large_net_usd=0.0,
            large_net_usd=0.0,
            timestamp=datetime.now(timezone.utc),
        )


# =============================================================================
# R1, R4, R5, R6, R7, R8: Dual launchd plists, deploy scripts, CLI & SKILL.md
# =============================================================================


def test_dual_service_cli_and_deploy_scripts_p1_9(tmp_path: Path) -> None:
    web_plist_path = REPO_ROOT / "deploy" / "com.zyquant.web.plist"
    daemon_plist_path = REPO_ROOT / "deploy" / "com.zyquant.daemon.plist"
    assert web_plist_path.exists()
    assert daemon_plist_path.exists()

    # R1: Validate both plists via plutil -lint and assert exact keys
    res_lint = subprocess.run(
        ["plutil", "-lint", str(web_plist_path), str(daemon_plist_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_lint.returncode == 0, res_lint.stdout + res_lint.stderr

    web_plist = plistlib.loads(web_plist_path.read_bytes())
    assert web_plist["Label"] == "com.zyquant.web"
    assert web_plist["RunAtLoad"] is True
    assert web_plist["KeepAlive"] is True
    assert web_plist["ThrottleInterval"] == 10
    assert web_plist["WorkingDirectory"] == "/tmp"
    assert web_plist["StandardOutPath"] == "/tmp/zy-quant-web.out.log"
    assert web_plist["StandardErrorPath"] == "/tmp/zy-quant-web.err.log"
    prog_joined = " ".join(web_plist["ProgramArguments"])
    assert ".venv/bin/zy-quant" in prog_joined
    assert "dashboard" in prog_joined
    assert "caffeinate" not in prog_joined

    # R4, R5, R6, R7, R8: Validate all shell scripts (bash -n, zero Chinese, zero active manual_start)
    zh_re = re.compile(r"[\u4e00-\u9fff]")
    for sh_path in sorted((REPO_ROOT / "deploy").glob("*.sh")):
        txt = sh_path.read_text(encoding="utf-8")
        assert not zh_re.search(txt), f"Chinese character found in {sh_path.name}"
        assert "manual_start" not in txt, f"Active manual_start reference left in {sh_path.name}"
        chk = subprocess.run(["bash", "-n", str(sh_path)], capture_output=True, text=True, check=False)
        assert chk.returncode == 0, chk.stderr

    run_sh = (REPO_ROOT / "deploy" / "run_daemon.sh").read_text(encoding="utf-8")
    assert "sleep 30" not in run_sh
    assert "daemon --scheduled" in run_sh
    assert "/usr/bin/caffeinate -is" in run_sh
    assert "wait" in run_sh

    start_sh = (REPO_ROOT / "deploy" / "start.sh").read_text(encoding="utf-8")
    assert "com.zyquant.web" in start_sh and "com.zyquant.daemon" in start_sh
    assert "sudo -n" in start_sh
    assert not re.search(r"(?m)^\s*sudo\s+pmset\b", start_sh)
    assert 'http://${WEB_HOST}:${WEB_PORT}/' in start_sh

    stop_sh = (REPO_ROOT / "deploy" / "stop.sh").read_text(encoding="utf-8")
    assert "com.zyquant.web" in stop_sh and "com.zyquant.daemon" in stop_sh
    assert "sudo -n" in stop_sh
    # R7: com.zyquant.web bootout MUST precede pkill cleanup
    assert stop_sh.index('launchctl bootout "${DOMAIN}/${WEB_LABEL}"') < stop_sh.index("pkill -TERM")
    assert 'launchctl kill SIGTERM "${DOMAIN}/${DAEMON_LABEL}"' in stop_sh

    # R5: Zero active manual_start in cli.py and SKILL.md
    cli_src = (REPO_ROOT / "src" / "zy_quant" / "cli.py").read_text(encoding="utf-8")
    skill_src = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
    assert "manual_start" not in cli_src
    assert "manual_start" not in skill_src
    assert "com.zyquant.web" in skill_src

    # CLI parser accepts `daemon --scheduled`
    parsed = build_parser().parse_args(["daemon", "--scheduled"])
    assert parsed.cmd == "daemon" and parsed.scheduled is True

    # R4 & R6: Real subprocess checks on run_daemon.sh (off-hours <0.5s exit 0, clean exit 0 without restart, SIGTERM <2s)
    fake_root = tmp_path / "fake_repo"
    (fake_root / "deploy").mkdir(parents=True)
    (fake_root / ".venv" / "bin").mkdir(parents=True)
    shutil.copy2(REPO_ROOT / "deploy" / "run_daemon.sh", fake_root / "deploy" / "run_daemon.sh")

    # (a) Off-hours pre-wake skip exits 0 rapidly
    fake_py = fake_root / ".venv" / "bin" / "python"
    fake_py.write_text("#!/usr/bin/env bash\necho 'NO|AFTER_HOURS|2026-12-23 20:00 ET|810'\n", encoding="utf-8")
    fake_py.chmod(0o755)
    t0 = time.monotonic()
    res_skip = subprocess.run(
        ["/bin/bash", str(fake_root / "deploy" / "run_daemon.sh")],
        capture_output=True,
        text=True,
        check=False,
    )
    elapsed_skip = time.monotonic() - t0
    assert res_skip.returncode == 0
    assert elapsed_skip < 1.0

    # (b) Active window + clean daemon exit 0 exits once (zero crash-restart loop)
    fake_py.write_text("#!/usr/bin/env bash\necho 'YES|ACTIVE_WINDOW|2026-12-23 09:20 ET|10'\n", encoding="utf-8")
    counter_file = tmp_path / "invocations.txt"
    fake_zy = fake_root / ".venv" / "bin" / "zy-quant"
    fake_zy.write_text(
        f"#!/usr/bin/env bash\necho \"$*\" >> '{counter_file}'\nexit 0\n",
        encoding="utf-8",
    )
    fake_zy.chmod(0o755)
    res_clean = subprocess.run(
        ["/bin/bash", str(fake_root / "deploy" / "run_daemon.sh")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_clean.returncode == 0
    lines = counter_file.read_text(encoding="utf-8").strip().splitlines()
    assert lines == ["daemon --scheduled"]

    # (c) SIGTERM forwards immediately and terminates child well under 2 seconds
    ready_file = tmp_path / "daemon_ready.flag"
    sigterm_file = tmp_path / "daemon_got_sigterm.flag"
    fake_zy.write_text(
        f"#!{sys.executable}\n"
        "import pathlib, signal, sys, time\n"
        f"ready = pathlib.Path({str(ready_file)!r})\n"
        f"got = pathlib.Path({str(sigterm_file)!r})\n"
        "def _h(s, f):\n"
        "    got.write_text('OK')\n"
        "    sys.exit(0)\n"
        "signal.signal(signal.SIGTERM, _h)\n"
        "ready.write_text('READY')\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    fake_zy.chmod(0o755)
    proc = subprocess.Popen(
        ["/bin/bash", str(fake_root / "deploy" / "run_daemon.sh")],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 5.0
    while not ready_file.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert ready_file.exists()
    t_sig = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    rc = proc.wait(timeout=3.0)
    sig_elapsed = time.monotonic() - t_sig
    assert rc == 0
    assert sig_elapsed < 2.0
    assert sigterm_file.exists()


# =============================================================================
# R2: Scheduled between-tick auto-exit (all 4 codes, active orders, early-close, fractional)
# =============================================================================


def test_scheduled_auto_exit_rules_and_between_tick_lifecycle(tmp_path: Path) -> None:
    # Active open orders globally defer ALL idle exits (even on weekend!)
    weekend_utc = datetime(2026, 12, 20, 14, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    should_exit, code = evaluate_scheduled_auto_exit_window(
        weekend_utc, "swing_1d", active_order_count=1, open_gap_done=True, post_close_done=True, all_gtc_protected=True
    )
    assert should_exit is False and code == "WAIT_ORDERS|1"

    # Non-trading day
    should_exit, code = evaluate_scheduled_auto_exit_window(
        weekend_utc, "swing_1d", active_order_count=0, open_gap_done=False, post_close_done=False, all_gtc_protected=True
    )
    assert should_exit is True and code == "EXIT_IDLE_NON_TRADING_DAY"

    # Overnight (< 09:10 ET)
    overnight_utc = datetime(2026, 12, 22, 8, 55, tzinfo=ET_TZ).astimezone(timezone.utc)
    should_exit, code = evaluate_scheduled_auto_exit_window(
        overnight_utc, "swing_1d", active_order_count=0, open_gap_done=False, post_close_done=False, all_gtc_protected=False
    )
    assert should_exit is True and code == "EXIT_IDLE_OVERNIGHT"

    # Midday GTC-armed on regular close day (2026-12-22 closes 16:00 ET)
    midday_reg = datetime(2026, 12, 22, 10, 15, tzinfo=ET_TZ).astimezone(timezone.utc)
    should_exit, code = evaluate_scheduled_auto_exit_window(
        midday_reg, "swing_1d", active_order_count=0, open_gap_done=True, post_close_done=False, all_gtc_protected=True
    )
    assert should_exit is True and code == "EXIT_IDLE_MIDDAY_GTC_ARMED"

    # Midday stays awake when unprotected/fractional position exists
    should_exit, code = evaluate_scheduled_auto_exit_window(
        midday_reg, "swing_1d", active_order_count=0, open_gap_done=True, post_close_done=False, all_gtc_protected=False
    )
    assert should_exit is False and code == "KEEP_RUNNING"

    # Midday stays awake on 13:00 ET early-close day (2026-12-24), even if all_gtc_protected=True
    early_close_midday = datetime(2026, 12, 24, 10, 15, tzinfo=ET_TZ).astimezone(timezone.utc)
    should_exit, code = evaluate_scheduled_auto_exit_window(
        early_close_midday, "swing_1d", active_order_count=0, open_gap_done=True, post_close_done=False, all_gtc_protected=True
    )
    assert should_exit is False and code == "KEEP_RUNNING"

    # Post-close STILL exits on early-close day and with fractional positions (no 24/7 caffeinate leak!)
    early_close_after = datetime(2026, 12, 24, 13, 6, tzinfo=ET_TZ).astimezone(timezone.utc)
    should_exit, code = evaluate_scheduled_auto_exit_window(
        early_close_after, "swing_1d", active_order_count=0, open_gap_done=True, post_close_done=True, all_gtc_protected=False
    )
    assert should_exit is True and code == "EXIT_IDLE_POST_CLOSE"

    # Pre-wake gate stays consistent with early-close and off-hours
    ok_wknd, r_wknd = evaluate_pre_wake_gate(weekend_utc, "swing_1d", False, False, False)
    assert ok_wknd is False and r_wknd == "SKIP_NON_TRADING_DAY"
    ok_early, _ = evaluate_pre_wake_gate(early_close_midday, "swing_1d", True, False, False)
    assert ok_early is True

    # TradingDaemon.run_forever(scheduled_auto_exit=True) exits cleanly AFTER tick completes and writes SCHEDULED_STANDBY
    settings = _make_isolated_settings(tmp_path)
    store = StateStore(tmp_path / "sched.db")
    daemon = TradingDaemon(settings, store=store, market_data=_MockMarketData({}))
    ticks: List[str] = []
    daemon.startup_reconcile = lambda: {"broker_connected": True}  # type: ignore[method-assign]

    def _fake_step(**_kw: Any) -> Dict[str, Any]:
        ticks.append("completed_tick")
        return {"phase": "POST_CLOSE_SETTLEMENT", "regime": "GREEN", "entries": [], "exits": [], "next_sleep_minutes": 15}

    daemon.step_scheduled = _fake_step  # type: ignore[method-assign]
    daemon.evaluate_scheduled_auto_exit = lambda now_utc=None: (True, "EXIT_IDLE_POST_CLOSE")  # type: ignore[method-assign]
    daemon.run_forever(scheduled_auto_exit=True)

    assert ticks == ["completed_tick"]
    hb = store.get_flag("daemon_heartbeat")
    assert hb is not None and hb["state"] == "SCHEDULED_STANDBY" and hb["alive"] is False


# =============================================================================
# R3: Daemon config hot-reload on (st_mtime_ns, st_size)
# =============================================================================


def test_daemon_config_reload_signature_and_missing_dir_noop(tmp_path: Path) -> None:
    settings = _make_isolated_settings(tmp_path, {"account_tier": "tier_3k"})
    store = StateStore(tmp_path / "reload.db")
    daemon = TradingDaemon(settings, store=store, market_data=_MockMarketData({}))

    # Unchanged files -> no reload
    assert daemon.refresh_config_if_needed() is False

    # Mutate settings.local.json -> reloads once (including market_data + broker fields), then no-ops again
    local_p = tmp_path / "config" / "settings.local.json"
    cfg_data = json.loads(local_p.read_text(encoding="utf-8"))
    cfg_data["account_tier"] = "tier_10k"
    cfg_data["broker_provider"] = "alpaca_paper"
    cfg_data["alpaca"] = {"enabled": True, "api_key": "NEW_KEY", "secret_key": "NEW_SEC", "feed": "sip"}
    local_p.write_text(json.dumps(cfg_data, indent=2) + "\n  ", encoding="utf-8")

    # Attach writable market_data attributes to verify Alpaca hot-reload in daemon
    daemon.market_data.enabled = False  # type: ignore[attr-defined]
    daemon.market_data.api_key = ""  # type: ignore[attr-defined]
    daemon.market_data.secret_key = ""  # type: ignore[attr-defined]
    daemon.market_data.feed = "iex"  # type: ignore[attr-defined]

    assert daemon.refresh_config_if_needed() is True
    assert daemon.settings.active_tier_key == "tier_10k"
    assert daemon.settings.runtime_cfg.broker_provider == "alpaca_paper"
    assert daemon.market_data.api_key == "NEW_KEY"  # type: ignore[attr-defined]
    assert daemon.market_data.feed == "sip"  # type: ignore[attr-defined]
    assert daemon.refresh_config_if_needed() is False

    # Absent config directory (isolated test fixture) -> safe no-op without replacing injected deps
    empty_root = tmp_path / "no_cfg"
    empty_root.mkdir()
    daemon.settings = daemon.settings.model_copy(update={"root_dir": empty_root})
    orig_gw = daemon.gateway
    assert daemon.refresh_config_if_needed() is False
    assert daemon.gateway is orig_gw


# =============================================================================
# R9, R10, R11, R12: Web single-writer boundary, HTTP 409, config memo, 30s TTL
# =============================================================================


def test_web_single_writer_passive_observer_409_memo_and_ttl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # R9: Config default is False and tracked config/settings.json has false
    assert WebServerConfig().auto_start_daemon is False
    tracked_json = json.loads((REPO_ROOT / "config" / "settings.json").read_text(encoding="utf-8"))
    assert tracked_json["web"]["auto_start_daemon"] is False

    settings = _make_isolated_settings(tmp_path)

    reg_calls = 0
    reconcile_calls = 0
    status_calls = 0

    class _SpyGateway:
        trd_env_name = "SIMULATE"
        account_mode = "MARGIN"

        def register_order_callback(self, _cb: Any) -> None:
            nonlocal reg_calls
            reg_calls += 1

        def is_connected(self) -> bool:
            return True

        def has_target_account(self) -> bool:
            return False

        def get_broker_status(self) -> Dict[str, Any]:
            nonlocal status_calls
            status_calls += 1
            return {
                "connected": True,
                "broker_provider": "paper_local",
                "trd_env": "SIMULATE",
                "account_mode": "MARGIN",
                "account_summary": {},
            }

        def close(self) -> None:
            pass

    monkeypatch.setattr("zy_quant.runtime.daemon.create_broker_gateway", lambda _s: _SpyGateway())
    monkeypatch.setattr(web_app_mod, "create_broker_gateway", lambda _s: _SpyGateway())

    orig_reconcile = TradingDaemon.startup_reconcile

    def _spy_reconcile(self: TradingDaemon) -> Dict[str, Any]:
        nonlocal reconcile_calls
        reconcile_calls += 1
        return orig_reconcile(self)

    monkeypatch.setattr(TradingDaemon, "startup_reconcile", _spy_reconcile)

    web_ctx = ControlCenterApplication(settings)
    assert web_ctx.daemon.passive_observer is True
    assert not hasattr(web_ctx, "_scheduler_loop")
    assert reg_calls == 0
    assert reconcile_calls == 0

    # R11: Config refresh memoized under _cfg_lock
    load_count = 0
    orig_load = AppSettings.load

    def _spy_load(root_dir: Optional[Path] = None) -> AppSettings:
        nonlocal load_count
        load_count += 1
        return orig_load(root_dir)

    monkeypatch.setattr(AppSettings, "load", classmethod(lambda cls, root_dir=None: _spy_load(root_dir)))
    assert web_ctx.refresh_config_if_needed() is False
    assert web_ctx.refresh_config_if_needed() is False
    assert load_count == 0

    # Mutating broker config reloads passively with 0 callback registrations and 0 reconciles
    local_p = tmp_path / "config" / "settings.local.json"
    d_cfg = json.loads(local_p.read_text(encoding="utf-8"))
    d_cfg["account_mode"] = "CASH"
    local_p.write_text(json.dumps(d_cfg, indent=2) + "\n   ", encoding="utf-8")
    assert web_ctx.refresh_config_if_needed() is True
    assert load_count == 1
    assert reg_calls == 0
    assert reconcile_calls == 0

    # R12: 30-second TTL cache on get_broker_status()
    fake_clock = [100.0]
    monkeypatch.setattr(web_app_mod.time, "monotonic", lambda: fake_clock[0])
    web_ctx.invalidate_broker_status_cache()
    web_ctx.get_cached_broker_status()
    web_ctx.get_cached_broker_status()
    fake_clock[0] = 125.0
    web_ctx.get_cached_broker_status()
    assert status_calls == 1
    fake_clock[0] = 131.0
    web_ctx.get_cached_broker_status()
    assert status_calls == 2

    # R9 & R10: FastAPI lifespan spawns no scheduler task; POST /api/daemon/toggle returns HTTP 409
    monkeypatch.setattr(web_app_mod, "ctx", web_ctx)
    with TestClient(app) as client:
        r_on = client.post("/api/daemon/toggle", json={"running": True})
        r_off = client.post("/api/daemon/toggle", json={"running": False})
        assert r_on.status_code == 409
        assert r_off.status_code == 409


# =============================================================================
# R13: GET /api/dashboard and /api/overview perform zero SQLite/bar_cache writes
# =============================================================================


def test_dashboard_readonly_zero_writes_on_empty_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _make_isolated_settings(tmp_path)
    web_ctx = ControlCenterApplication(settings)

    write_calls: List[str] = []
    orig_set_flag = web_ctx.store.set_flag
    orig_save_wl = web_ctx.store.save_watchlist_scores

    def _spy_set_flag(key: str, value: Any) -> None:
        write_calls.append(f"set_flag:{key}")
        orig_set_flag(key, value)

    def _spy_save_wl(*args: Any, **kwargs: Any) -> None:
        write_calls.append("save_watchlist_scores")
        orig_save_wl(*args, **kwargs)

    monkeypatch.setattr(web_ctx.store, "set_flag", _spy_set_flag)
    monkeypatch.setattr(web_ctx.store, "save_watchlist_scores", _spy_save_wl)
    if web_ctx.daemon.bar_cache is not None:
        monkeypatch.setattr(
            web_ctx.daemon.bar_cache,
            "upsert_bars",
            lambda *_a, **_kw: write_calls.append("upsert_bars") or 0,
        )

    monkeypatch.setattr(web_app_mod, "ctx", web_ctx)
    client = TestClient(app)
    resp_dash = client.get("/api/dashboard")
    resp_ov = client.get("/api/overview")
    assert resp_dash.status_code == 200
    assert resp_ov.status_code == 200
    assert write_calls == []
    assert resp_dash.json()["daemon_status"] == "SCHEDULED_STANDBY"
    assert resp_dash.json()["daemon_running"] is False


# =============================================================================
# R14, R15, R16: POST /api/scan read-only, causal RTH poison-bar, EOD write guard
# =============================================================================


def test_readonly_scan_zero_broker_calls_during_rth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _make_isolated_settings(tmp_path)
    end_d = date(2026, 12, 22)
    rth_utc = datetime(2026, 12, 22, 11, 30, tzinfo=ET_TZ).astimezone(timezone.utc)
    syms = ["QQQ", "SPY", "NVDA", "MSFT", "AAPL"]
    daily = _make_synthetic_daily_series(syms, end_d, num_days=270, bull_mode=True)
    bars_15m = {
        sym: [
            Bar(
                sym,
                datetime(2026, 12, 22, 9, 30 + i * 15, tzinfo=ET_TZ).astimezone(timezone.utc),
                daily[sym][-2].close,
                daily[sym][-2].close * 1.01,
                daily[sym][-2].close * 0.99,
                daily[sym][-2].close * 1.005,
                150_000.0,
            )
            for i in range(2)
        ]
        for sym in syms
    }
    web_ctx = ControlCenterApplication(settings)
    web_ctx.daemon.market_data = _MockMarketData(daily, bars_15m)

    connect_calls = 0
    reconcile_calls = 0
    order_calls = 0
    step_calls = 0

    def _fail_connect() -> bool:
        nonlocal connect_calls
        connect_calls += 1
        return True

    def _fail_reconcile(*_a: Any, **_kw: Any) -> List[Any]:
        nonlocal reconcile_calls
        reconcile_calls += 1
        return []

    def _fail_order(*_a: Any, **_kw: Any) -> Optional[str]:
        nonlocal order_calls
        order_calls += 1
        return "SHOULD-NOT-RUN"

    def _fail_step(*_a: Any, **_kw: Any) -> Dict[str, Any]:
        nonlocal step_calls
        step_calls += 1
        return {}

    # Pin POST /api/scan's run_readonly_scan to a deterministic RTH timestamp (11:30 ET)
    orig_ro_scan = web_ctx.daemon.swing_pipeline.run_readonly_scan
    monkeypatch.setattr(
        web_ctx.daemon.swing_pipeline,
        "run_readonly_scan",
        lambda now_utc=None, check_edgar=False, reconcile_orders=False: orig_ro_scan(
            now_utc=rth_utc, check_edgar=check_edgar, reconcile_orders=reconcile_orders
        ),
    )
    monkeypatch.setattr(web_ctx.daemon.gateway, "connect", _fail_connect)
    monkeypatch.setattr(web_ctx.daemon.gateway, "place_limit_order", _fail_order)
    monkeypatch.setattr(web_ctx.daemon, "reconcile_open_orders", _fail_reconcile)
    monkeypatch.setattr(web_ctx.daemon, "step_scheduled", _fail_step)
    monkeypatch.setattr(web_app_mod, "ctx", web_ctx)

    client = TestClient(app)
    resp = client.post("/api/scan")
    assert resp.status_code == 200
    body = resp.json()["cycle"]
    assert body["readonly_scan"] is True
    assert body["phase"] == "IDLE_GTC_ARMED"
    assert connect_calls == 0
    assert reconcile_calls == 0
    assert order_calls == 0
    assert step_calls == 0


def test_readonly_scan_poison_bar_rth_causality(tmp_path: Path) -> None:
    settings = _make_isolated_settings(tmp_path)
    end_d = date(2026, 12, 22)
    syms = ["QQQ", "SPY", "NVDA", "MSFT", "AAPL"]
    clean_1d = _make_synthetic_daily_series(syms, end_d, num_days=270, bull_mode=True)
    poison_1d = _make_synthetic_daily_series(
        syms, end_d, num_days=270, bull_mode=True, poison_end_day_close=0.01
    )

    # Build 15m session bars for end_d from 09:30 ET .. 13:00 ET (decision at 11:30 ET)
    decision_utc = datetime(2026, 12, 22, 11, 30, tzinfo=ET_TZ).astimezone(timezone.utc)
    bars_15m_clean: Dict[str, List[Bar]] = {}
    bars_15m_poison: Dict[str, List[Bar]] = {}
    for sym in syms:
        ref_px = clean_1d[sym][-2].close * 1.01
        c_list: List[Bar] = []
        p_list: List[Bar] = []
        for slot in range(16):
            tot_m = 9 * 60 + 30 + slot * 15
            ts = datetime(end_d.year, end_d.month, end_d.day, tot_m // 60, tot_m % 60, tzinfo=ET_TZ).astimezone(
                timezone.utc
            )
            b = Bar(sym, ts, ref_px, ref_px * 1.005, ref_px * 0.995, ref_px * 1.002, 200_000.0)
            c_list.append(b)
            if tot_m >= (11 * 60 + 30):
                p_list.append(Bar(sym, ts, 0.01, 0.01, 0.01, 0.01, 999_999_999.0))
            else:
                p_list.append(b)
        bars_15m_clean[sym] = c_list
        bars_15m_poison[sym] = p_list

    st_clean = StateStore(tmp_path / "ro_clean.db")
    st_poison = StateStore(tmp_path / "ro_poison.db")
    d_clean = TradingDaemon(settings, store=st_clean, market_data=_MockMarketData(clean_1d, bars_15m_clean))
    d_poison = TradingDaemon(settings, store=st_poison, market_data=_MockMarketData(poison_1d, bars_15m_poison))

    res_clean = d_clean.swing_pipeline.run_readonly_scan(now_utc=decision_utc, reconcile_orders=False)
    res_poison = d_poison.swing_pipeline.run_readonly_scan(now_utc=decision_utc, reconcile_orders=False)

    assert res_clean["regime"] == res_poison["regime"]
    assert res_clean["breadth_above_sma50_pct"] == res_poison["breadth_above_sma50_pct"]
    wl_clean = [(r["symbol"], r["total_score"], r["price"]) for r in st_clean.get_watchlist_scores()]
    wl_poison = [(r["symbol"], r["total_score"], r["price"]) for r in st_poison.get_watchlist_scores()]
    assert wl_clean == wl_poison and len(wl_clean) > 0


def test_readonly_scan_eod_guard_skips_watchlist_write(tmp_path: Path) -> None:
    settings = _make_isolated_settings(tmp_path)
    end_d = date(2026, 12, 22)
    syms = ["QQQ", "SPY", "NVDA", "MSFT", "AAPL"]
    daily = _make_synthetic_daily_series(syms, end_d, num_days=270, bull_mode=True)
    store = StateStore(tmp_path / "eod_guard.db")
    daemon = TradingDaemon(settings, store=store, market_data=_MockMarketData(daily))

    # Inside EOD_DECISION_WINDOW (15:45 ET) while EOD not completed -> must skip watchlist write
    eod_utc = datetime(2026, 12, 22, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    res_eod = daemon.swing_pipeline.run_readonly_scan(now_utc=eod_utc, reconcile_orders=False)
    assert res_eod["watchlist_write_skipped"] is True
    assert res_eod["watchlist_refreshed"] is False
    assert store.get_watchlist_scores() == []

    # Outside EOD_DECISION_WINDOW (11:00 ET) -> persists normally
    midday_utc = datetime(2026, 12, 22, 11, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    res_mid = daemon.swing_pipeline.run_readonly_scan(now_utc=midday_utc, reconcile_orders=False)
    assert res_mid["watchlist_write_skipped"] is False
    assert res_mid["watchlist_refreshed"] is True
    assert len(store.get_watchlist_scores()) > 0


# =============================================================================
# R17 & R18: In-memory EOD candidate selection & Kill-Switch SGOV sweep guard
# =============================================================================


def test_eod_in_memory_candidates_immune_to_sqlite_tampering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _make_isolated_settings(tmp_path)
    end_d = date(2026, 12, 22)
    syms = ["QQQ", "SPY", "SGOV", "NVDA", "MSFT"]
    daily = _make_synthetic_daily_series(syms, end_d, num_days=270, bull_mode=True)
    store = StateStore(tmp_path / "toctou.db")
    daemon = TradingDaemon(settings, store=store, market_data=_MockMarketData(daily))

    # Poison get_watchlist_scores() to return empty list as if another process wiped/altered SQLite
    monkeypatch.setattr(store, "get_watchlist_scores", lambda: [])

    captured_inputs: List[List[str]] = []
    orig_select = daemon.swing_pipeline.swing_scorer.select_active_top_n

    def _spy_select(scored_rows: Any, *args: Any, **kwargs: Any) -> Any:
        captured_inputs.append([str(r["symbol"]) for r in scored_rows])
        return orig_select(scored_rows, *args, **kwargs)

    monkeypatch.setattr(daemon.swing_pipeline.swing_scorer, "select_active_top_n", _spy_select)

    eod_utc = datetime(2026, 12, 22, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    daemon.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_utc)

    assert len(captured_inputs) == 1
    assert "NVDA" in captured_inputs[0] and "MSFT" in captured_inputs[0]


def test_kill_switch_blocks_sweep_and_withholds_eod_latch_until_unhalted(tmp_path: Path) -> None:
    settings = _make_isolated_settings(tmp_path)
    end_d = date(2026, 12, 22)
    syms = ["QQQ", "SPY", "SGOV", "NVDA", "MSFT"]
    # Bear market -> RED regime (no equity buys, so only SGOV sweep would run!)
    bear_daily = _make_synthetic_daily_series(syms, end_d, num_days=270, bull_mode=False)
    store = StateStore(tmp_path / "halt_sweep.db")
    daemon = TradingDaemon(settings, store=store, market_data=_MockMarketData(bear_daily))

    # Engage Kill-Switch before EOD_DECISION_WINDOW
    store.set_halted(True, "Emergency operator halt")
    eod_utc_1 = datetime(2026, 12, 22, 15, 40, tzinfo=ET_TZ).astimezone(timezone.utc)
    res_halted = daemon.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_utc_1)

    assert res_halted["halted"] is True
    assert res_halted["entries"] == []
    assert "SGOV" not in store.get_positions()
    assert store.get_flag(f"eod_entries_done_{end_d.isoformat()}") is None
    assert store.has_completed_pipeline_phase(end_d.isoformat(), "EOD_DECISION_WINDOW") is False

    # Direct call into _sweep_idle_cash_to_treasury() while halted also returns None
    direct_msg = daemon.swing_pipeline._sweep_idle_cash_to_treasury(
        sweep_sym="SGOV",
        ask_price=100.0,
        equity_usd=3000.0,
        cash_usd=3000.0,
        acct_mode="MARGIN",
        remote_raw_settled=None,
        batch_filled_cost_usd=0.0,
        now_utc=eod_utc_1,
        session_date=end_d,
        tier_key="tier_3k",
        tier=settings.active_tier_profile,
        has_acc=False,
    )
    assert direct_msg is None

    # Release Kill-Switch during same EOD window -> next scheduled tick runs SGOV sweep and completes EOD!
    store.set_halted(False, "")
    eod_utc_2 = datetime(2026, 12, 22, 15, 48, tzinfo=ET_TZ).astimezone(timezone.utc)
    res_resumed = daemon.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_utc_2)

    assert res_resumed.get("already_completed") is False
    assert "SGOV" in store.get_positions()
    assert store.get_flag(f"eod_entries_done_{end_d.isoformat()}") is not None
    assert store.has_completed_pipeline_phase(end_d.isoformat(), "EOD_DECISION_WINDOW") is True


# =============================================================================
# R19, R20, R21: WAL init-only pragma, busy_timeout=30000, 5k chunking, atomic earnings
# =============================================================================


def test_wal_and_atomic_cache_hygiene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    st = StateStore(tmp_path / "wal_state.db")
    bc = HistoricalBarCache(tmp_path / "wal_bars.db")

    # R19: Check busy_timeout=30000, WAL mode, explicit connection close, and no WAL pragma on _connect()
    with st._connect() as conn:
        assert conn.execute("PRAGMA busy_timeout;").fetchone()[0] == 30000
        assert str(conn.execute("PRAGMA journal_mode;").fetchone()[0]).lower() == "wal"
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute("SELECT 1")

    with bc._connect() as bconn:
        assert bconn.execute("PRAGMA busy_timeout;").fetchone()[0] == 30000
        assert str(bconn.execute("PRAGMA journal_mode;").fetchone()[0]).lower() == "wal"
    with pytest.raises(sqlite3.ProgrammingError):
        bconn.execute("SELECT 1")

    # Verify _connect() source does NOT execute PRAGMA journal_mode=WAL
    import inspect

    assert "journal_mode=WAL" not in inspect.getsource(StateStore._connect)
    assert "journal_mode=WAL" not in inspect.getsource(HistoricalBarCache._connect)

    # R20: 12,500 bars commit in 3 separate <=5,000-row transactions
    base_ts = datetime(2025, 1, 2, 14, 30, tzinfo=timezone.utc)
    bars_12500 = [
        Bar("NVDA", base_ts + timedelta(minutes=i), 100.0, 101.0, 99.0, 100.5, 1000.0)
        for i in range(12500)
    ]
    connect_opens = 0
    orig_bc_connect = bc._connect

    def _counting_connect():
        nonlocal connect_opens
        connect_opens += 1
        return orig_bc_connect()

    monkeypatch.setattr(bc, "_connect", _counting_connect)
    inserted = bc.upsert_bars("15m", bars_12500)
    assert inserted == 12500
    assert connect_opens == 3
    assert bc.stats()["total_bars"] == 12500

    # R21: EarningsCalendarFeed atomic PID/TID-unique write via os.replace()
    earn_path = tmp_path / "cache" / "earnings_calendar.json"
    replace_calls: List[tuple[Path, Path]] = []
    orig_replace = os.replace

    def _spy_replace(src: Any, dst: Any) -> None:
        replace_calls.append((Path(src), Path(dst)))
        orig_replace(src, dst)

    monkeypatch.setattr(os, "replace", _spy_replace)
    feed = EarningsCalendarFeed(cache_path=earn_path)
    now_u = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
    feed._write_disk_cache(
        now_u, {"NVDA": EarningsEvent(symbol="NVDA", report_date=date(2027, 2, 24), timing="AMC")}
    )
    assert len(replace_calls) == 1
    src_tmp, dst_final = replace_calls[0]
    assert dst_final == earn_path
    assert str(os.getpid()) in src_tmp.name and str(threading.get_ident()) in src_tmp.name
    assert list(earn_path.parent.glob("*.tmp")) == []
    loaded = json.loads(earn_path.read_text(encoding="utf-8"))
    assert loaded["events"]["NVDA"]["timing"] == "AMC"


# =============================================================================
# R22, R23, R24: Schwab fcntl.flock, coherent token/remark merge, oid isolation
# =============================================================================


def test_schwab_flock_token_concurrent_refresh_dedup(tmp_path: Path) -> None:
    token_path = tmp_path / ".schwab_tokens.json"
    now_ts = time.time()
    token_path.write_text(
        json.dumps(
            {
                "access_token": "EXPIRED_TOK",
                "refresh_token": "RT_INIT",
                "access_expires_at": now_ts - 10.0,
                "refresh_issued_at": now_ts - 3600.0,
                "refresh_expires_at": now_ts + 5 * 86400.0,
                "account_hash": "HASH_01",
                "account_mode": "MARGIN",
                "order_remarks": {},
            }
        ),
        encoding="utf-8",
    )

    refresh_posts = 0
    post_lock = threading.Lock()

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal refresh_posts
        time.sleep(0.12)
        with post_lock:
            refresh_posts += 1
            seq = refresh_posts
        return httpx.Response(
            200,
            json={
                "access_token": f"FRESH_AT_{seq}",
                "refresh_token": f"FRESH_RT_{seq}",
                "expires_in": 1800,
            },
        )

    cfg = SchwabConnectionConfig(app_key="AK", app_secret="AS", account_hash="HASH_01")
    ad1 = SchwabGatewayAdapter(
        cfg, trd_env="REAL", token_file=token_path, http_client=httpx.Client(transport=httpx.MockTransport(_handler))
    )
    ad2 = SchwabGatewayAdapter(
        cfg, trd_env="REAL", token_file=token_path, http_client=httpx.Client(transport=httpx.MockTransport(_handler))
    )

    results: List[Optional[str]] = [None, None]
    barrier = threading.Barrier(2)

    def _worker(idx: int, ad: SchwabGatewayAdapter) -> None:
        barrier.wait()
        results[idx] = ad._ensure_valid_access_token(now_ts=now_ts)

    t1 = threading.Thread(target=_worker, args=(0, ad1))
    t2 = threading.Thread(target=_worker, args=(1, ad2))
    t1.start()
    t2.start()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)
    assert not t1.is_alive() and not t2.is_alive()

    # Exactly 1 OAuth refresh POST across both concurrent adapters (and zero flock self-deadlock!)
    assert refresh_posts == 1
    assert results == ["FRESH_AT_1", "FRESH_AT_1"]
    lock_file = Path(f"{token_path}.lock")
    assert lock_file.exists()
    assert stat.S_IMODE(lock_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600


def test_schwab_token_merge_order_remarks_and_coherent_bundle(tmp_path: Path) -> None:
    token_path = tmp_path / ".schwab_tokens.json"
    now_ts = time.time()
    cfg = SchwabConnectionConfig(app_key="AK", app_secret="AS")

    # Daemon writes fresher access_expires_at (same refresh_expires_at) + daemon order remark
    token_path.write_text(
        json.dumps(
            {
                "access_token": "AT_DAEMON_NEWER",
                "refresh_token": "RT_DAEMON_ROTATED",
                "access_expires_at": now_ts + 1700.0,
                "refresh_issued_at": now_ts - 100.0,
                "refresh_expires_at": now_ts + 5 * 86400.0,
                "account_hash": "DISK_HASH_999",
                "account_mode": "MARGIN",
                "order_remarks": {"OID-DAEMON-1": "BUY-NVDA"},
            }
        ),
        encoding="utf-8",
    )

    # Stale adapter holds older access_expires_at and its own remark
    stale = SchwabGatewayAdapter(cfg, trd_env="REAL", token_file=token_path)
    stale._tokens["access_token"] = "AT_STALE_OLD"
    stale._tokens["refresh_token"] = "RT_STALE_OLD"
    stale._tokens["access_expires_at"] = now_ts + 300.0
    stale._order_remarks = {"OID-WEB-2": "REMARK-2"}
    stale._save_tokens_to_disk()

    saved = json.loads(token_path.read_text(encoding="utf-8"))
    # Preserved coherent newer disk bundle (same refresh_expires_at, strictly newer access_expires_at)
    assert saved["access_token"] == "AT_DAEMON_NEWER"
    assert saved["refresh_token"] == "RT_DAEMON_ROTATED"
    # Merged both disk and in-memory order_remarks (and synced back into stale._order_remarks)
    assert saved["order_remarks"]["OID-DAEMON-1"] == "BUY-NVDA"
    assert saved["order_remarks"]["OID-WEB-2"] == "REMARK-2"
    assert stale._order_remarks["OID-DAEMON-1"] == "BUY-NVDA"
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600

    # exchange_authorization_code() merges disk order_remarks and preserves disk account_hash
    def _exch_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/v1/oauth/token"):
            return httpx.Response(
                200,
                json={"access_token": "AT_NEW_SESSION", "refresh_token": "RT_NEW_SESSION", "expires_in": 1800},
            )
        return httpx.Response(200, json=[{"accountNumber": "123", "hashValue": "DISK_HASH_999"}])

    exch = SchwabGatewayAdapter(
        cfg,
        trd_env="REAL",
        token_file=token_path,
        http_client=httpx.Client(transport=httpx.MockTransport(_exch_handler)),
    )
    exch.account_hash = ""
    exch._order_remarks = {}
    exch.exchange_authorization_code("https://127.0.0.1:8182/?code=ABC%40123", now_ts=now_ts + 10.0)
    after_exch = json.loads(token_path.read_text(encoding="utf-8"))
    assert after_exch["access_token"] == "AT_NEW_SESSION"
    assert after_exch["refresh_token"] == "RT_NEW_SESSION"
    assert after_exch["account_hash"] == "DISK_HASH_999"
    assert after_exch["order_remarks"]["OID-DAEMON-1"] == "BUY-NVDA"
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600


def test_schwab_place_order_oid_isolation_on_save_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token_path = tmp_path / ".schwab_tokens.json"
    now_ts = time.time()
    token_path.write_text(
        json.dumps(
            {
                "access_token": "VALID_AT",
                "refresh_token": "VALID_RT",
                "access_expires_at": now_ts + 1500.0,
                "refresh_expires_at": now_ts + 5 * 86400.0,
                "account_hash": "HASH_LIVE",
            }
        ),
        encoding="utf-8",
    )

    def _order_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            201,
            headers={"Location": "https://api.schwabapi.com/trader/v1/accounts/HASH_LIVE/orders/987654321"},
        )

    cfg = SchwabConnectionConfig(app_key="AK", app_secret="AS", account_hash="HASH_LIVE")
    ad = SchwabGatewayAdapter(
        cfg,
        trd_env="REAL",
        token_file=token_path,
        http_client=httpx.Client(transport=httpx.MockTransport(_order_handler)),
    )
    monkeypatch.setattr(ad, "_save_tokens_to_disk", lambda: (_ for _ in ()).throw(OSError("Disk full")))

    oid = ad.place_limit_order("NVDA", OrderSide.BUY, 2.0, 150.0, remark="ENTRY-NVDA")
    assert oid == "987654321"


# =============================================================================
# R25, R26, R27: Single-rotator log ownership, rollover tailing, cursor reset
# =============================================================================


def test_shared_log_tail_single_rotator_rollover_and_masking(tmp_path: Path) -> None:
    # Clear any pre-existing RotatingFileHandlers for deterministic test isolation
    root_logger = logging.getLogger()
    saved_handlers = list(root_logger.handlers)
    try:
        for h in list(root_logger.handlers):
            if isinstance(h, RotatingFileHandler):
                root_logger.removeHandler(h)

        # R25: Web attaches 0 RotatingFileHandlers
        settings = _make_isolated_settings(tmp_path)
        _web = ControlCenterApplication(settings)
        assert not any(isinstance(h, RotatingFileHandler) for h in root_logger.handlers)

        # R25: Headless daemon attaches sole RotatingFileHandler on logs/overnight.log
        fh = configure_daemon_file_logging(tmp_path)
        rot_handlers = [h for h in root_logger.handlers if isinstance(h, RotatingFileHandler)]
        assert len(rot_handlers) == 1
        assert Path(fh.baseFilename).resolve() == (tmp_path / "logs" / "overnight.log").resolve()
    finally:
        for h in list(root_logger.handlers):
            if h not in saved_handlers:
                root_logger.removeHandler(h)
                h.close()

    # R26: Rotation-safe (st_ino, st_size) tailing draining overnight.log.1 + Schwab account hash masking
    log_file = tmp_path / "tail_test" / "overnight.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    log_file.write_text(
        "2026-12-22 15:35:01,120 [INFO] zy_quant.runtime.daemon: Initial tick ok\n",
        encoding="utf-8",
    )
    ring = RingBufferLogHandler(capacity=100)
    tailer = OvernightLogTailer(log_file, ring)
    assert tailer.poll() == 1

    # Append sensitive line BEFORE rollover, then rotate overnight.log -> overnight.log.1 and create new overnight.log
    with open(log_file, "a", encoding="utf-8") as f:
        f.write(
            "2026-12-22 15:35:10,500 [WARNING] zy_quant.gateway.schwab: GET /trader/v1/accounts/SECRET_HASH_ABC/orders failed\n"
        )
    rotated = log_file.with_name("overnight.log.1")
    os.replace(log_file, rotated)
    log_file.write_text(
        "2026-12-22 15:35:12,000 [INFO] zy_quant.runtime.pipeline: Post-rollover line\n",
        encoding="utf-8",
    )

    ingested = tailer.poll()
    assert ingested == 2
    rows = ring.query(since_id=0, limit=50)
    assert [r["message"] for r in rows] == [
        "Initial tick ok",
        "GET /trader/v1/accounts/***/orders failed",
        "Post-rollover line",
    ]
    assert "SECRET_HASH_ABC" not in json.dumps(rows)
    assert mask_sensitive_log_text("/trader/v1/accounts/XYZ999/orders") == "/trader/v1/accounts/***/orders"


def test_log_cursor_reset_after_web_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _make_isolated_settings(tmp_path)
    web_ctx = ControlCenterApplication(settings)
    web_ctx.log_buffer.append_custom("INFO", "server", "fresh line after restart")
    cur_latest = web_ctx.log_buffer.latest_id
    assert cur_latest >= 1

    monkeypatch.setattr(web_app_mod, "ctx", web_ctx)
    client = TestClient(app)
    # Browser polling with stale pre-restart since_id=9999 must receive true server latest_id (< 9999)
    resp = client.get("/api/logs?since_id=9999")
    assert resp.status_code == 200
    data = resp.json()
    assert data["logs"] == []
    assert data["latest_id"] == cur_latest
    assert data["latest_id"] < 9999

    # Verify log_console.js resets latestId to 0, re-polls, and re-renders on res.latest_id < this.latestId
    js_src = (REPO_ROOT / "src" / "zy_quant" / "web" / "static" / "js" / "components" / "log_console.js").read_text(
        encoding="utf-8"
    )
    assert "res.latest_id < this.latestId" in js_src
    assert "this.latestId = 0" in js_src
    assert "sinceId: 0" in js_src
    assert "this._renderRows();" in js_src


# =============================================================================
# R28, R29, R30: Unified daemon_heartbeat, standby telemetry, UI markers, banner fix
# =============================================================================


def test_daemon_heartbeat_and_telemetry_states_and_next_wake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = StateStore(tmp_path / "telemetry.db")
    base_now = datetime(2026, 12, 22, 10, 0, tzinfo=ET_TZ).astimezone(timezone.utc)

    # Empty DB -> SCHEDULED_STANDBY
    t0 = compute_daemon_telemetry(store, now_utc=base_now)
    assert t0["daemon_status"] == "SCHEDULED_STANDBY"
    assert t0["daemon_running"] is False
    assert t0["next_scheduled_wake"]["next_wake_et_str"] == "2026-12-22 15:25 ET"

    # Early-close day (2026-12-24 closes 13:00 ET): after 09:20 ET, next wake skips 15:25 ET and jumps to next trading day 09:20 ET (2026-12-28)
    early_mid = datetime(2026, 12, 24, 10, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    nw_early = next_scheduled_daemon_wake(early_mid)
    assert nw_early["next_wake_et_str"] == "2026-12-28 09:20 ET"

    # Fresh ACTIVE heartbeat -> ACTIVE
    store.set_flag(
        "daemon_heartbeat",
        {
            "state": "ACTIVE",
            "alive": True,
            "pid": 12345,
            "next_sleep_minutes": 5,
            "timestamp": (base_now - timedelta(seconds=60)).isoformat(),
        },
    )
    t_act = compute_daemon_telemetry(store, now_utc=base_now)
    assert t_act["daemon_status"] == "ACTIVE"
    assert t_act["daemon_running"] is True

    # Stale ACTIVE heartbeat (> max(180, 5*60 + 120) = 420s) -> STALE
    store.set_flag(
        "daemon_heartbeat",
        {
            "state": "ACTIVE",
            "alive": True,
            "pid": 12345,
            "next_sleep_minutes": 5,
            "timestamp": (base_now - timedelta(seconds=500)).isoformat(),
        },
    )
    t_stale = compute_daemon_telemetry(store, now_utc=base_now)
    assert t_stale["daemon_status"] == "STALE"
    assert t_stale["daemon_running"] is False

    # Explicit SIGTERM shutdown -> STOPPED (even if auto-exit window is idle!)
    settings = _make_isolated_settings(tmp_path)
    daemon = TradingDaemon(settings, store=store, market_data=_MockMarketData({}))
    daemon.startup_reconcile = lambda: {"broker_connected": True}  # type: ignore[method-assign]

    def _sig_step(**_kw: Any) -> Dict[str, Any]:
        daemon._stop_requested = True
        return {"phase": "OPEN_GAP_GUARD", "regime": "GREEN", "entries": [], "exits": [], "next_sleep_minutes": 5}

    daemon.step_scheduled = _sig_step  # type: ignore[method-assign]
    daemon.evaluate_scheduled_auto_exit = lambda now_utc=None: (True, "EXIT_IDLE_MIDDAY_GTC_ARMED")  # type: ignore[method-assign]
    daemon.run_forever(scheduled_auto_exit=True)
    t_stopped = compute_daemon_telemetry(store, now_utc=base_now)
    assert t_stopped["daemon_status"] == "STOPPED"
    assert t_stopped["daemon_running"] is False

    # Already-completed phase tick STILL updates ACTIVE daemon_heartbeat
    today_et_iso = base_now.astimezone(ET_TZ).date().isoformat()
    store.record_pipeline_phase(today_et_iso, "OPEN_GAP_GUARD", "COMPLETED", {"ok": True})
    res_dup = daemon.swing_pipeline.run_phase(
        PipelinePhase.OPEN_GAP_GUARD,
        now_utc=datetime(2026, 12, 22, 9, 40, tzinfo=ET_TZ).astimezone(timezone.utc),
    )
    assert res_dup["already_completed"] is True
    hb_dup = store.get_flag("daemon_heartbeat")
    assert hb_dup["state"] == "ACTIVE" and hb_dup["pid"] == os.getpid()

    # GET /api/dashboard exposes daemon_status, daemon_running, daily_pipeline_runs, next_scheduled_wake
    web_ctx = ControlCenterApplication(settings)
    web_ctx.store = store
    web_ctx.portfolio_svc.store = store
    monkeypatch.setattr(web_app_mod, "ctx", web_ctx)
    client = TestClient(app)
    dash = client.get("/api/dashboard").json()
    assert "daemon_status" in dash
    assert dash["daemon_running"] == (dash["daemon_status"] == "ACTIVE")
    assert isinstance(dash["daily_pipeline_runs"], list)
    assert "next_wake_et_str" in dash["next_scheduled_wake"]

    # Web UI rendering markers exist in index.html, app.js, overview.js
    idx_html = (REPO_ROOT / "src" / "zy_quant" / "web" / "static" / "index.html").read_text(encoding="utf-8")
    app_js = (REPO_ROOT / "src" / "zy_quant" / "web" / "static" / "js" / "app.js").read_text(encoding="utf-8")
    ov_js = (REPO_ROOT / "src" / "zy_quant" / "web" / "static" / "js" / "views" / "overview.js").read_text(
        encoding="utf-8"
    )
    assert "hdrDaemonBadge" in idx_html and "hdrDaemonBadge" in app_js
    assert "daily_pipeline_runs" in ov_js and "next_scheduled_wake" in ov_js and "ovDaemonTelemetry" in ov_js


def test_fallback_alert_banner_surfaces_schwab_alerts_with_alpaca_active(tmp_path: Path) -> None:
    settings = _make_isolated_settings(tmp_path)
    web_ctx = ControlCenterApplication(settings)
    web_ctx.daemon.market_data = _MockMarketData({}, alpaca_creds=True)

    # 1. Schwab offline while Alpaca is configured -> fallback_alert populated even though is_fallback_or_fake is False
    conn_offline = web_ctx.get_sanitized_connection_status(
        raw_broker={
            "connected": False,
            "broker_provider": "schwab",
            "trd_env": "REAL",
            "account_mode": "MARGIN",
            "token_expires_in_hours": None,
            "token_renewal_needed": False,
        }
    )
    assert conn_offline["alpaca_configured"] is True
    assert conn_offline["is_fallback_or_fake"] is False
    assert "Charles Schwab API offline" in conn_offline["fallback_alert"]

    # 2. Schwab connected with <= 48h OAuth token expiry while Alpaca is configured -> fallback_alert populated
    conn_expiring = web_ctx.get_sanitized_connection_status(
        raw_broker={
            "connected": True,
            "broker_provider": "schwab",
            "trd_env": "REAL",
            "account_mode": "MARGIN",
            "token_expires_in_hours": 18.5,
            "token_renewal_needed": True,
        }
    )
    assert conn_expiring["is_fallback_or_fake"] is False
    assert "18.5h" in conn_expiring["fallback_alert"]

    # 3. app.js gates #fallbackAlertBanner strictly on conn.fallback_alert (not conn.is_fallback_or_fake)
    app_js = (REPO_ROOT / "src" / "zy_quant" / "web" / "static" / "js" / "app.js").read_text(encoding="utf-8")
    assert "if (conn.fallback_alert)" in app_js
    assert "conn.is_fallback_or_fake && conn.fallback_alert" not in app_js


def test_git_revision_resolves_linked_worktree_branch_and_commit(tmp_path: Path) -> None:
    common_git = tmp_path / "main_repo" / ".git"
    wt_meta = common_git / "worktrees" / "wt_p1_9"
    (common_git / "refs" / "heads" / "feat").mkdir(parents=True)
    wt_meta.mkdir(parents=True)
    (common_git / "refs" / "heads" / "feat" / "demo").write_text(
        "abcdef1234567890abcdef1234567890abcdef12\n", encoding="utf-8"
    )
    (wt_meta / "HEAD").write_text("ref: refs/heads/feat/demo\n", encoding="utf-8")
    (wt_meta / "commondir").write_text("../..\n", encoding="utf-8")

    wt_root = tmp_path / "wt_root"
    settings = _make_isolated_settings(wt_root)
    (wt_root / ".git").write_text(f"gitdir: {wt_meta}\n", encoding="utf-8")

    web_ctx = ControlCenterApplication(settings)
    rev = web_ctx.get_git_revision()
    assert rev == {"branch": "feat/demo", "commit": "abcdef1"}
