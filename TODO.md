# zy-quant Active Roadmap & Engineering TODO

Active engineering backlog for `zy-quant`. Completed milestones (`[P0]`, `[P1]` Alpaca/Universe, `[P1]` Swing Pipeline Redesign, `[P1.5]` Schwab/Alpaca Broker Migration, `[P4]`) are archived in [`HISTORY.md`](HISTORY.md).

---

## Priority Legend

- **`[P1.8]` `SGOV` / `BIL` Idle Cash Treasury Sweep for `Schwab` Margin (Next Up)** — Replaces Schwab's near-zero (`~0.05%`) cash sweep with automated `SGOV` (`0–3 Month US Treasury ETF`, `~3.9%–4.5%` yield, `$0` commission, `$0.01` spread) cash parking during `RED` defensive regimes and unallocated cash slots, with `T+0` pre-entry liquidation on the operator's verified `MARGIN` account (zero `GFV` and zero `PDT` hit when held `>= T+1`), directly feeding realistic risk-free carry into `[P2]`'s `2021–2026` multi-cycle validation.
- **`[P2]` Multi-Cycle (`2021–2026`) Swing Validation, Setup Ablation & Legacy De-Bloat** — Enforces `G8` anti-over-engineering across `2021` Bull, `2022` Bear, and `2023–2026` cycles: ablates entry setups & challenger adaptive indicators against fixed baselines (keeping only net-positive math), calibrates `tier_3k` / `tier_10k` / `tier_25k` / `tier_100k` under `Schwab` (`$0`) friction + `SGOV` carry, and removes `~1,500+` lines of superseded `intraday_15m` / Futu-era code paths.
- **`[P3]` Cross-Project SQLite Intel Contract** — Read-only schema consumption for the standalone Pre/Post-Market LLM Intel Agent project.
- **`[P5]` Zero-Remote-Desktop Dev / Prod Split (`MacBook-Air.local`), Web OAuth Renewal & Tailscale Mesh** — Separates local development/backtesting from lightweight zero-GUI 24/5 production execution (`Schwab` REST/WS + `Alpaca`) on `zyang@MacBook-Air.local` using Tailscale private mesh networking, built-in 15-second Web Dashboard Schwab OAuth renewal, and one-command `deploy/upgrade_prod.sh` release (zero remote-desktop or CI runner daemons).

---

## `[P1.8]` `SGOV` / `BIL` Idle Cash Treasury Sweep for `Schwab` Margin
**Target Branch:** `feat/sgov-cash-sweep-p1-8`

Unlocks `~3.9%–4.5%` annualized US Treasury yield on idle cash in Charles Schwab International (`type: "MARGIN"`, where default cash sweep pays `~0.05%` and `SWVXX` mutual fund cannot be traded intraday via API). Placed **ahead of `[P2]`** so that both live funding and `[P2]`'s `2021–2026` 6-year multi-cycle backtest (especially across multi-month `2022` Bear Market `RED` cash locks) capture true risk-free Treasury carry.

### Functions & Tasks
- [x] **1. Treasury Cash-Sweep Config & Risk/Slot Isolation (`config/strategy.yaml`, `src/zy_quant/config.py`, `risk/mandate_gate.py`)**
  - [x] Add `CashSweepConfig` (`enabled: bool = true`, `symbol: str = "SGOV"`, `min_sweep_cash_usd: float = 500.0`, `reserve_buffer_pct: float = 0.02`, `require_settled_or_margin: bool = true`).
  - [x] Exclude `sweep_symbol` (`SGOV` / `BIL`) from equity `max_concurrent_positions` slot count, GICS sector concentration caps, `60d` pairwise correlation checks, portfolio drawdown heat (`0R` principal risk), and server-side `GTC STOP` placement.
- [x] **2. Deterministic EOD Sweep & `T+0` Pre-Buy Liquidation (`src/zy_quant/runtime/pipeline.py`, `runtime/daemon.py`)**
  - [x] **Pre-Buy Liquidation (`EOD_DECISION_WINDOW` Step A):** When approved swing `BUY` candidates require cash exceeding uninvested `cash_usd` and an open `SGOV` sweep position exists (held `>= T+1` trading day so selling `SGOV` incurs **0 FINRA `PDT` day trades**), submit a marketable `LIMIT SELL` on the required whole shares of `SGOV` first; on `MARGIN` accounts (`equity >= $2,000`), sold `SGOV` proceeds immediately credit `availableFunds` / `buyingPower` for `T+0` equity `BUY` execution with zero `GFV`.
  - [x] **Post-Decision Idle Cash Parking (`EOD_DECISION_WINDOW` Step B):** After all equity exits and entries are processed, if residual idle cash (or `100%` cash during `RED` defensive regime) exceeds `min_sweep_cash_usd` (`$500`) and no `SGOV` sale occurred today (preventing same-day `SGOV` buy+sell `PDT` round trips), sweep residual whole shares into `SGOV` via marketable `LIMIT BUY`.
- [x] **3. Historical `SGOV` / Risk-Free Carry in `BacktestEngine` (`src/zy_quant/backtest/engine.py`, `tests/`)**
  - [x] Model idle-cash `SGOV` sweep in `BacktestEngine.run_swing()` (using cached `SGOV` `1d` bars when present or historical Fed Funds / 3M T-Bill rate schedule across `2021–2026`) and add deterministic unit tests verifying `0` `PDT` round-trip increments, `0` slot starvation for alpha equity setups, and accurate `MARGIN` vs. `CASH` `T+1` settlement handling.

---

## `[P2]` Multi-Cycle (`2021–2026`) Swing Validation, `G8` Setup/Formula Ablation & Legacy De-Bloat
**Target Branch:** `feat/low-freq-swing-p2`

Validates and simplifies `zy-quant`'s swing math across full multi-regime US market cycles (**`2021` Bull, `2022` `-33%` Nasdaq Bear, `2023–2024` Recovery, and `2025–2026` AI Cycle**) on top of `[P1]`'s 4-Phase EOD pipeline and `[P1.5]`'s `Schwab` (`$0`) / `Alpaca Paper` execution stack, strictly enforcing `SKILL.md` Gate **`G8` (Anti-Over-Engineering & Multi-Cycle A/B Gate)**.  
*(Note: Initial `2.2x 1d ATR` / `9.0%` stop decoupling, `14d` time stop, Nasdaq `BMO`/`AMC` parsing, `+14d` entry buffer, and 3-tier `PRE_EARNINGS_CUSHION` + `GTC` qty sync were already delivered in `[P1]`. While `15:45 ET` EOD-only stop ratcheting outperformed `15m` intraday ratcheting `+22.81% / PF 2.11` vs. `+17.12% / PF 1.69` on the `1.55Y` `2025–2026` window due to intraday wick choking, across the full 6-year `2021–2026` multi-cycle window (`1,483` days including `2022` Bear & `2023` Recovery) `EOD-only` (`+14.53%, PF 1.15, MaxDD 20.27%, 555 RPCs`) and `15m` (`+15.15%..+17.48%, PF 1.15..1.18, MaxDD 20.55%..20.85%, 1,456 RPCs`) are near-equal—confirming Two-Window `EOD-only` via **`G8` Occam's Reliability Tie-Breaker** for `-62%` broker modify RPCs and minimal active wake surface.)*

### Functions & Tasks
- [ ] **1. Tier Calibration & Universe Hygiene under `Schwab` (`$0`) Economics (`config/tiers.yaml`, `config/strategy.yaml`, `config/universe_100.yaml`)**
  - [ ] Re-scope `tier_1k` explicitly as **`Smoke-Test / Plumbing Tier`**; finalize `tier_3k` (`$3,000` starter swing tier), `tier_10k`, `tier_25k` (`$25,000` Schwab International tier), and `tier_100k` (`4–5` slots, `risk_per_trade_pct: 0.015`, `max_trades_per_week: 5`); disable legacy intraday `friday_min_cushion_r: null` in `swing_1d`.
  - [ ] Replace post-split `< $50` equities (`CMG`, `BSX`) in `config/universe_100.yaml` via objective `rebalance_universe_with_buffer()`.
- [ ] **2. Survivorship-Free `2021–2026` Data Backfill, PIT Constituents & Historical Earnings (`config/pit_universe_2021_2026.csv`, `data/cache/historical_earnings_2021_2026.json`)**
  - [ ] Cache `2021-01-01 -> 2026-11-30` split-adjusted Alpaca `1d` bars into `data/cache/market_bars.db`.
  - [ ] Populate `config/pit_universe_2021_2026.csv` for `PointInTimeUniverseFilter` (gating post-2021 IPOs/additions such as `CEG, GEV, ARM, PLTR` by true inclusion date while including 2021 incumbents that drew down in 2022 such as `PYPL, ZM, DOCU, NFLX`) to eliminate hindsight bias.
  - [ ] Seed `data/cache/historical_earnings_2021_2026.json` (`2021–2026` quarterly earnings dates + `BMO`/`AMC` timing) so 6-year walk-forward runs exercise `+14d` blackouts, `PRE_EARNINGS_CUSHION`, and `PEAD` faithfully.
- [ ] **3. `G8` Multi-Cycle Ablation Study & Challenger Indicator Gate (`src/zy_quant/strategy/signals_swing.py`, `adaptive.py`)**
  - [ ] **Entry Setup Subtraction Ablation (`2021–2026`):** Benchmark each of the 4 setups (`VCP_PIVOT_BREAKOUT`, `DAILY_PULLBACK_EMA21`, `DONCHIAN_20D_RS`, `PEAD_CONTINUATION`) individually and in minimal pairs across `2021–2026`; **delete** any setup or threshold branch that fails to improve multi-cycle `PF` / `MaxDD` net of complexity.
  - [ ] **Challenger vs. Fixed Baseline Gate (`adaptive.py`):** Evaluate candidate `compute_adaptive_vol_thresholds()` (252d rolling 80th/95th vol quantiles) and `compute_daily_efficiency_atr_mult()` (20d daily Kaufman ER Chandelier scaling) strictly as **challenger hypotheses** against fixed `SMA50/SMA200 + Breadth` and fixed `4.0x 1d ATR` Chandelier across `2021–2026`. Adopt **only** if a challenger achieves materially higher multi-cycle risk-adjusted return (`PF` & `MaxDD`); otherwise reject and keep the closed-form fixed baseline.
  - [ ] **Legacy `intraday_15m` & Futu-Era De-Bloat (`~1,500+` lines removal):**
    - [ ] Retire the superseded `15m` intraday strategy stack: delete `src/zy_quant/strategy/signals.py` (`IntradaySignalEngine`), remove `TradingDaemon.run_cycle()` & `refresh_watchlist()` 15m polling loop (`src/zy_quant/runtime/daemon.py`), remove the 15m bar loop in `BacktestEngine` (`src/zy_quant/backtest/engine.py`), remove 15m `build_position_plan()` / `step_position()` (`src/zy_quant/strategy/exit_models.py`), remove `MarketRegimeDetector` (`src/zy_quant/intel/regime.py`) and `ConservativeWatchlistScorer` (`src/zy_quant/intel/watchlist_scorer.py`), and strip `intraday_15m` branches from CLI, Web UI (`overview.js`), and `deploy/run_daemon.sh`.
    - [ ] Delete dead Futu-era `CapitalFlowSnapshot` model and `get_capital_flow()` no-op methods across `src/zy_quant/models.py`, `src/zy_quant/gateway/base.py`, `alpaca_adapter.py`, and `yfinance_adapter.py`.
    - [ ] Remove obsolete Futu HK `T+0` intraday config fields (`enable_t0_eod_exit`, `eod_weak_exit_below_r`, `friday_min_cushion_r` in `config/tiers.yaml` & `src/zy_quant/config.py`) and unused `src/zy_quant/intel/edgar_form4.py` (`SecEdgarForm4Scanner`).
- [ ] **4. Walk-Forward Validation & Risk X-Ray Diagnostics (`src/zy_quant/backtest/walk_forward.py`)**
  - [ ] Validate across **2021 Bull**, **2022 Nasdaq `-33%` Bear**, **2023–2024 Recovery**, and **2025–2026 AI Cycle** under `SchwabZeroFeeModel` + `MARGIN` (`PDT` / `SGOV` sweep) and `CASH` (`T+1` `settled_cash_usd`) rules.
  - [ ] Output **Top 5 Drawdown Episodes** (`peak_date -> trough_date -> recovery_date`, `depth_pct`, and `max_underwater_trading_days` including unrecovered end-of-window drawdowns) + per-holding volatility contribution, anchoring `QQQ / SPY` returns strictly to the first evaluated session open.
  - [ ] Run **2x Realized Slippage & Fee Stress Replay** across Frozen Train -> Out-of-Sample -> Holdout folds (applying `2x` friction strictly to realized fill deductions while holding ex-ante `edge_to_fee_multiple` constant to isolate pure cost sensitivity).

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
  - [ ] Keep background `launchd` service disarmed on Dev Mac (`./deploy/stop.sh --superkill`) so it never competes with Prod on `Schwab` / `Alpaca Paper` APIs or submits duplicate orders.
  - [ ] Run `.venv/bin/pytest` and `.venv/bin/zy-quant backtest` locally anywhere via `AlpacaMarketDataAdapter` + local `bar_cache` (`data/cache/market_bars.db`).
  - [ ] Configure SSH public-key auth (`ssh-copy-id zyang@<tailscale-or-lan-host>`) for passwordless one-command release deployment and diagnostics.
- [ ] **2. Zero-GUI Prod Runtime & On-Demand Release Script (`deploy/bootstrap_prod.sh`, `deploy/upgrade_prod.sh`)**
  - [ ] Add idempotent English-only `deploy/bootstrap_prod.sh` to provision Python 3.12 `.venv` (`uv`), directory layout, `config/settings.local.json` (`chmod 600`), `launchd` Two-Window `StartCalendarInterval` (`09:20 ET` & `15:25 ET`), and non-interactive `sudo -n pmset` wake schedule warning fallback on `MacBook-Air.local`.
  - [ ] Add idempotent English-only `deploy/upgrade_prod.sh` (invocable locally or remotely via `ssh zyang@MacBook-Air.local "~/Dev/zy-quant/deploy/upgrade_prod.sh [--start]"`): resolve repo root independently of `cwd` -> record whether `zy-quant dashboard` is currently running -> `git fetch origin main && git merge --ff-only origin/main` (strictly preserving gitignored `data/*.db*`, `data/.schwab_tokens.json`, and `config/settings.local.json`) -> `.venv/bin/pip install -e .` -> run `.venv/bin/pytest -q` gate -> sync `deploy/com.zyquant.daemon.plist` -> if `zy-quant dashboard` was running (or `--start` is passed), invoke `./deploy/start.sh` (re-arming one-shot `data/.manual_start` so off-hours/weekend restarts do not exit early in `run_daemon.sh`) and verify `/api/dashboard` `git_revision.commit` matches `git rev-parse --short=7 HEAD`; otherwise leave scheduled off-hours sleep undisturbed.
- [ ] **3. Built-In 15-Second Web Dashboard Schwab OAuth Renewal (`src/zy_quant/web/app.py`, `src/zy_quant/web/static/js/views/overview.js`, `tests/`)**
  - [ ] Expose synchronous threadpool `GET /api/auth/schwab/url`: call `ctx.refresh_config_if_needed()`, resolve the active `SchwabGatewayAdapter` (or instantiate a scoped `SchwabGatewayAdapter` from `ctx.settings.runtime_cfg.schwab` when another `broker_provider` is active, returning `HTTP 400` if `schwab.app_key` / `app_secret` are unconfigured), and return `{authorize_url, callback_url, token_expires_in_hours, token_renewal_needed}` via `build_authorization_url()` without leaking `app_secret` or existing tokens.
  - [ ] Expose synchronous threadpool `POST /api/auth/schwab/exchange` accepting `{redirect_url_or_code}`: invoke `exchange_authorization_code()` to atomically write `chmod 600` `data/.schwab_tokens.json`, trigger `daemon.startup_reconcile()` when `SchwabGatewayAdapter` is active, catch `ValueError` / `httpx.HTTPError` into sanitized `HTTP 400` responses via `_sanitize_err()` (never logging raw `?code=`, `access_token`, `refresh_token`, or `account_hash`), and return `ctx.get_sanitized_connection_status()`.
  - [ ] Add a lightweight **"Renew Schwab OAuth"** action in the Web Dashboard header/status banner (usable from iPhone Safari or Dev Mac browser over Tailscale): Step 1 opens `authorize_url` in a new tab; Step 2 accepts the pasted `https://127.0.0.1:8182/?code=...` address-bar URL and completes 7-day token renewal in place, covered by deterministic FastAPI unit tests.
- [ ] **4. Tailscale Private Mesh & Clash Verge Split-Tunneling (`config/settings.local.json`)**
  - [ ] Install **Tailscale** across Prod (`MacBook-Air.local`), Dev Mac, and mobile devices; bind Prod `web.host` in gitignored `config/settings.local.json` to the private Tailscale IP (`100.x.y.z`, port `8088`) or `127.0.0.1` (never `0.0.0.0` and never committed to tracked `config/settings.json`).
  - [ ] **Clash Verge Split-Tunneling Rules:**
    - Route **`api.schwabapi.com` / `streamer-api.schwab.com`**, **`data.alpaca.markets` / `paper-api.alpaca.markets` / `api.alpaca.markets`**, **`query1.finance.yahoo.com` / `fc.yahoo.com`**, and **`github.com`** via **`PROXY`**.
    - Exclude Tailscale CGNAT subnet **`100.64.0.0/10`** and `.local` mDNS from Clash Verge TUN with **Bypass LAN** enabled on both Macs so Tailscale direct P2P and local SSH/HTTP `:8088` traffic never traverse the proxy.
