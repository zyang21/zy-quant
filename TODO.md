# zy-quant Active Roadmap & Engineering TODO

Active engineering backlog for `zy-quant`. Completed milestones (`[P0]`, `[P1]` Alpaca/Universe, `[P1]` Swing Pipeline Redesign, `[P1.5]` Schwab/Alpaca Broker Migration, `[P1.8]` `SGOV` / `BIL` Treasury Cash Sweep, `[P1.9]` Resident Web & Scheduled Daemon Decoupling, `[P2]` Multi-Cycle Swing Validation, `G8` Ablation & Legacy De-Bloat, `[P4]`) are archived in [`HISTORY.md`](HISTORY.md).

---

## Priority Legend

- **`[P3]` Cross-Project SQLite Intel Contract (Next Up)** — Read-only schema consumption for the standalone Pre/Post-Market LLM Intel Agent project.
- **`[P5]` Zero-Remote-Desktop Dev / Prod Split (`MacBook-Air.local`), Web OAuth Renewal & Tailscale Mesh** — Separates local development/backtesting from lightweight zero-GUI 24/5 production execution (`Schwab` REST/WS + `Alpaca`) on `zyang@MacBook-Air.local` using Tailscale private mesh networking, built-in 15-second Web Dashboard Schwab OAuth renewal, and one-command `deploy/upgrade_prod.sh` release (zero remote-desktop or CI runner daemons).
- **`[P6]` Decoupled Runtime Health Contract (`zy-quant doctor`) for External Ops Agent** — Keeps Prod `zy-quant` 100% deterministic and zero-Agent while exposing a read-only, sanitized Runtime + Log telemetry contract (`GET /api/doctor` & `zy-quant doctor --json` over Tailscale/SSH) consumed by an **external Ops Agent** (running on Dev Mac / external scheduler) to detect Prod host offline/missed-wake events, audit `GTC STOP` & ledger invariants, scan incremental log errors, and open fix PRs on Dev Mac without mutating Prod.

---

## `[P3]` SQLite Data Contract for Standalone External Intel Agent Project
**Target Branch (in `zy-quant`):** `feat/intel-db-contract`  
**External Repo:** Standalone Pre/Post-Market Agent Pipeline (runs outside RTH, e.g., `08:30 ET` & `17:30 ET`)

`zy-quant` remains a deterministic, zero-LLM-latency trading engine. The external Agent project writes structured intelligence rows into the shared SQLite WAL database (`data/zy_quant_sim.db` / `zy_quant_real.db`), and `zy-quant` reads them in `O(1)` during market hours.  
*(External Agent design note, inspired by `TauricResearch/TradingAgents`: use an adversarial **Bull Catalyst vs. Forensic Bear 8-K/Risk Debate** judged with mandatory source-URL/timestamp grounding before writing `veto_entry` or `catalyst_score_adj` to counter LLM optimism bias.)*

### Shared SQLite Schema Contract (`StateStore._init_db()`)
- [ ] **Table 1: `symbol_intel_overlay` (Written by External Agent, Read by `zy-quant`)**
  - `symbol TEXT PRIMARY KEY`
  - `veto_entry INTEGER NOT NULL DEFAULT 0` — Hard block on SEC 8-K red flags, DOJ/SEC probes, guidance cuts, secondary offerings, or earnings risk.
  - `veto_reason TEXT NOT NULL DEFAULT ''`
  - `catalyst_score_adj REAL NOT NULL DEFAULT 0.0` — Bounded `[-15.0, +15.0]` adjustment to `watchlist_scores.total_score`.
  - `next_earnings_date TEXT` — ISO `YYYY-MM-DD`.
  - `earnings_session TEXT NOT NULL DEFAULT 'UNKNOWN'` — `'BMO' | 'AMC' | 'UNKNOWN'`.
  - `source_url TEXT NOT NULL DEFAULT ''` — Mandatory primary filing/news URL for grounding verification.
  - `source_published_at TEXT NOT NULL DEFAULT ''` — ISO UTC timestamp; read-side enforces `source_published_at <= decision_ts` causality and non-empty `source_url` whenever `veto_entry=1` or `catalyst_score_adj != 0`.
  - `expires_at TEXT NOT NULL` — TTL guard so stale agent outputs automatically expire to neutral (`0.0`) if the external agent job fails to run.
  - `updated_at TEXT NOT NULL`
- [ ] **Table 2: `macro_blackout_windows` (Written by External Agent, Read by `MandateRiskGate`)**
  - `window_id TEXT PRIMARY KEY`
  - `event_name TEXT NOT NULL` (e.g., `FOMC Rate Decision`, `CPI Release`, `Fed Chair Press Conference`)
  - `start_utc TEXT NOT NULL`
  - `end_utc TEXT NOT NULL`
  - `action TEXT NOT NULL` (`BLOCK_NEW_ENTRIES` or `TIGHTEN_STOPS`)
  - `updated_at TEXT NOT NULL`
- [ ] **Read-Side Hooks in `zy-quant`**
  - [ ] `SwingWatchlistScorer`: Apply `veto_entry` and clamped `catalyst_score_adj` when `expires_at > now`.
  - [ ] `MandateRiskGate.check_entry()`: Reject new entries during active `macro_blackout_windows`.
  - [ ] Web Dashboard (`overview.js`): Display active Macro Blackout badges and Agent Veto reasons next to watchlist tickers.

---

## `[P5]` Zero-Remote-Desktop Dev / Prod Split (`MacBook-Air.local`), Web OAuth Renewal & Tailscale Mesh
**Target Branch:** `feat/prod-deploy-pipeline`

Decouple portable strategy development & backtesting (Dev Mac, on or off home Wi-Fi) from dedicated live/paper execution, SQLite state persistence, and Web Dashboard hosting on `zyang@MacBook-Air.local`. Enforces `G8` Occam's Razor: **zero remote-desktop software (`CrossDesk` / `RustDesk` / VNC) and zero persistent CI runner daemons**—all three operational workflows (weekly 15-second Schwab OAuth renewal, on-demand release deployment, and real-time Dashboard inspection) run natively over Tailscale HTTP/SSH.

### Functions & Tasks
- [ ] **1. Dev Machine Isolation & SSH Key Bootstrap (`deploy/stop.sh`)**
  - [ ] Keep both background `launchd` services (`com.zyquant.web` and `com.zyquant.daemon`) disarmed on Dev Mac (`./deploy/stop.sh --superkill`) so it never competes with Prod on `Schwab` / `Alpaca Paper` APIs or submits duplicate orders.
  - [ ] Run `.venv/bin/pytest` and `.venv/bin/zy-quant backtest` locally anywhere via `AlpacaMarketDataAdapter` + local `bar_cache` (`data/cache/market_bars.db`).
  - [ ] Configure SSH public-key auth (`ssh-copy-id zyang@<tailscale-or-lan-host>`) for passwordless one-command release deployment and diagnostics.
- [ ] **2. Zero-GUI Prod Runtime & On-Demand Release Script (`deploy/bootstrap_prod.sh`, `deploy/upgrade_prod.sh`)**
  - [ ] Add idempotent English-only `deploy/bootstrap_prod.sh` to provision Python 3.12 `.venv` (`uv`), directory layout, `config/settings.local.json` (`chmod 600`), resident `com.zyquant.web` (`RunAtLoad=true`, `KeepAlive=true`) + scheduled Two-Window `com.zyquant.daemon` (`09:20 ET` & `15:25 ET`), and non-interactive `sudo -n pmset -c sleep 0 displaysleep 2` warning fallback on `MacBook-Air.local` (keeping Tailscale `:8088`/SSH and `StartCalendarInterval` reachable 24/5 on AC wall power while preserving battery sleep).
  - [ ] Add idempotent English-only `deploy/upgrade_prod.sh` (invocable locally or remotely via `ssh zyang@MacBook-Air.local "~/Dev/zy-quant/deploy/upgrade_prod.sh [--start]"`): resolve repo root independently of `cwd` -> record whether `com.zyquant.web` / `com.zyquant.daemon` are currently loaded/running -> `git fetch origin main && git merge --ff-only origin/main` (strictly preserving gitignored `data/*.db*`, `data/.schwab_tokens.json`, and `config/settings.local.json`) -> `.venv/bin/pip install -e .` -> run `.venv/bin/pytest -q` gate -> sync both `com.zyquant.web.plist` and `com.zyquant.daemon.plist` -> if `com.zyquant.web` was loaded (or `--start` is passed), `kickstart -k` `com.zyquant.web` and verify `http://${WEB_HOST}:${WEB_PORT}/api/dashboard` `git_revision.commit` matches `git rev-parse --short=7 HEAD`; only `kickstart -k` `com.zyquant.daemon` if it was actively running at upgrade time (or currently inside an active scheduled window), leaving off-hours standby undisturbed.
- [ ] **3. Built-In 15-Second Web Dashboard Schwab OAuth Renewal (`src/zy_quant/web/app.py`, `src/zy_quant/web/static/js/views/overview.js`, `tests/`)**
  - [ ] Expose synchronous threadpool `GET /api/auth/schwab/url`: call `ctx.refresh_config_if_needed()`, resolve the active `SchwabGatewayAdapter` (or instantiate a scoped `SchwabGatewayAdapter` from `ctx.settings.runtime_cfg.schwab` when another `broker_provider` is active, returning `HTTP 400` if `schwab.app_key` / `app_secret` are unconfigured), and return `{authorize_url, callback_url, token_expires_in_hours, token_renewal_needed}` via `build_authorization_url()` without leaking `app_secret` or existing tokens.
  - [ ] Expose synchronous threadpool `POST /api/auth/schwab/exchange` accepting `{redirect_url_or_code}`: invoke `exchange_authorization_code()` under `[P1.9]`'s cross-process `fcntl.flock` (merging existing `order_remarks` into `chmod 600` `data/.schwab_tokens.json`), invalidate Web's `get_broker_status()` TTL cache (never running `daemon.startup_reconcile()` inside Web so single-writer isolation holds; `com.zyquant.daemon` picks up the renewed token via `_sync_tokens_if_disk_newer()`), catch `ValueError` / `httpx.HTTPError` into sanitized `HTTP 400` responses via `_sanitize_err()`, and return `ctx.get_sanitized_connection_status()`.
  - [ ] Add a lightweight **"Renew Schwab OAuth"** action in the Web Dashboard header/status banner (usable from iPhone Safari or Dev Mac browser over Tailscale): Step 1 opens `authorize_url` in a new tab; Step 2 accepts the pasted `https://127.0.0.1:8182/?code=...` address-bar URL and completes 7-day token renewal in place, covered by deterministic FastAPI unit tests.
- [ ] **4. Tailscale Private Mesh & Clash Verge Split-Tunneling (`config/settings.local.json`)**
  - [ ] Install **Tailscale** across Prod (`MacBook-Air.local`), Dev Mac, and mobile devices; bind Prod `web.host` in gitignored `config/settings.local.json` to the private Tailscale IP (`100.x.y.z`, port `8088`) or `127.0.0.1` (never `0.0.0.0` and never committed to tracked `config/settings.json`).
  - [ ] **Clash Verge Split-Tunneling Rules:**
    - Route **`api.schwabapi.com` / `streamer-api.schwab.com`**, **`data.alpaca.markets` / `paper-api.alpaca.markets` / `api.alpaca.markets`**, **`query1.finance.yahoo.com` / `fc.yahoo.com`**, and **`github.com`** via **`PROXY`**.
    - Exclude Tailscale CGNAT subnet **`100.64.0.0/10`** and `.local` mDNS from Clash Verge TUN with **Bypass LAN** enabled on both Macs so Tailscale direct P2P and local SSH/HTTP `:8088` traffic never traverse the proxy.

---

## `[P6]` Decoupled Runtime Health Contract (`zy-quant doctor`) for External Ops Agent
**Target Branch (in `zy-quant`):** `feat/runtime-health-doctor-p6`  
**External Consumer:** Standalone Ops Agent running on Dev Mac / external scheduler (never hosted inside the Prod trading process)

Enforces strict **System vs. Agent Separation** (mirroring `[P3]`): `zy-quant` on `MacBook-Air.local` remains a pure, deterministic trading engine with zero LLM/Agent dependencies, and exposes a read-only, secret-sanitized diagnostic snapshot (`GET /api/doctor` & `zy-quant doctor --json`). Because the **External Ops Agent** runs outside the Prod machine (e.g., at `08:30 UTC+8` after US post-close), it can also detect and alert when the Prod host itself is unreachable, powered off, or failed to wake.

### Functions & Tasks
- [ ] **1. Layer 1 — Read-Only Runtime & SQLite Contract Endpoint (`src/zy_quant/services/doctor.py`, `cli.py`, `web/app.py`)**
  - [ ] **4-Phase DAG Completion Audit (`daily_pipeline_runs`):** On any US trading day (`ET_TZ`), report whether `PRE_OPEN_SYNC`, `OPEN_GAP_GUARD`, `EOD_DECISION_WINDOW`, and `POST_CLOSE_SETTLEMENT` reached `COMPLETED` on schedule (allowing the external Ops Agent to catch silent hardware sleep or `launchd` missed wakes that emit zero log lines).
  - [ ] **Live Broker vs. SQLite Cross-Reconciliation & `100%` `GTC STOP` Parity:** Cross-check `StateStore.get_positions()` against live broker holdings (`get_open_positions()`) and active `WORKING` `GTC STOP` orders (`sync_open_orders()`), reporting whether every non-`TREASURY_SWEEP` whole-share (`>= 1.0 sh`) position has an active server-side stop with matching `floor(shares)` and trigger price, `$0.00` stateful ledger drift, `halt_state.halted == False`, and Schwab 7-day OAuth `token_expires_in_hours > 48h`.
- [ ] **2. Layer 2 — Incremental Log Anomaly & Degradation Digest (`logs/overnight.log`, `/tmp/zy-quant-daemon.err.log`, `/tmp/zy-quant-web.err.log`)**
  - [ ] Reuse `[P1.9]`'s rotation-safe file reader (`src/zy_quant/services/log_stream.py`) to support `?since_log_cursor=<int>` / `--since-cursor` across single-rotator `logs/overnight.log`, `/tmp/zy-quant-daemon.err.log`, and `/tmp/zy-quant-web.err.log` so the external Ops Agent can pull only newly appended log anomalies since its last poll.
  - [ ] Extract and structure silent runtime degradations (`LOCAL FALLBACK ACTIVE`, `order_list_query RPC unhealthy`, repeated `TTL 90s unfilled timeout`, `Broker rejected BUY/SELL`, and any `ERROR` / Python `Traceback`) with exact source file/line attribution while masking all credentials/account hashes.
- [ ] **3. Layer 3 — External Ops Agent Workflow & Read-Only Boundary (`tests/`)**
  - [ ] **Strict Read-Only Prod Boundary:** The external Ops Agent queries `http://<prod-tailscale-ip>:8088/api/doctor` (or runs `ssh zyang@MacBook-Air.local "~/Dev/zy-quant/.venv/bin/zy-quant doctor --json"` if Web UI is sleeping); if Prod is unreachable or reports `status != "PASS"`, the Ops Agent sends a mobile alert and (for code bugs) reproduces and opens a fix PR on the **Dev Mac**—never editing files directly on Prod.
  - [ ] Add deterministic unit tests covering `/api/doctor` and `zy-quant doctor --json` schema output, missed-phase detection, naked-position stop detection, log-cursor anomaly parsing, and secret sanitization.
