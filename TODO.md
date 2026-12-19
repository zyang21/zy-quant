# zy-quant Active Roadmap & Engineering TODO

Active engineering backlog for `zy-quant`. Completed milestones (`[P0]`, `[P1]` Alpaca/Universe, `[P1]` Swing Pipeline Redesign, `[P4]`) are archived in [`HISTORY.md`](HISTORY.md).

---

## Priority Legend

- **`[P1.5]` Broker Execution Migration: Charles Schwab API + Zinvest (`尊嘉`) Manual Bridge & Alpaca Cloud Paper (Next Up)** — Permanently drops Mainland-blocked `Futu` & `IBKR`; adds pure-HTTPS `SchwabGatewayAdapter` (`api.schwabapi.com`, `$0` commission, OAuth2 7-day token lifecycle), zero-daemon `AlpacaPaperExecutionAdapter` (`paper-api.alpaca.markets`), and `UTC+8`-friendly `ManualZinvestAdapter` (`$1.00/order` Zinvest fee model + 1-click ledger sync), paired with `T+1` `raw_settled_cash_usd` GFV protection and calibrated `tier_3k` / `tier_25k`.
- **`[P2]` Multi-Cycle (`2021–2026`) Swing Validation, Setup Ablation & Legacy De-Bloat** — Enforces `G8` anti-over-engineering across `2021` Bull, `2022` Bear, and `2023–2026` cycles: ablates entry setups & challenger adaptive indicators against fixed baselines (keeping only net-positive math), calibrates `tier_3k` / `tier_10k` / `tier_25k` / `tier_100k` under `Schwab` (`$0`) & `Zinvest` (`$1/order`) friction, and prunes superseded `intraday_15m` / Futu-only code paths if confirmed unused.
- **`[P3]` Cross-Project SQLite Intel Contract** — Read-only schema consumption for the standalone Pre/Post-Market LLM Intel Agent project.
- **`[P5]` Dev / Prod Split Architecture (`MacBook-Air.local`), Pure-Cloud Broker HTTPS & Mesh Networking** — Separates local development/backtesting from lightweight zero-GUI 24/5 production execution (`Schwab` REST/WS + `Alpaca` / `ManualZinvest`) on `zyang@MacBook-Air.local` with automated GitHub Actions deployment and private remote access.

---

## `[P1.5]` Broker Execution Migration: Charles Schwab API + Zinvest (`尊嘉`) Manual Bridge & Alpaca Paper
**Target Branch:** `feat/broker-schwab-manual-p1-5`

Replaces Mainland-blocked `FutuOpenD` and `IBKR` with a two-stage execution architecture: **(Stage A — Interim Live Bridge)** a `UTC+8`-friendly **Manual-Assist & Ledger-Sync Adapter** tailored for **Zinvest Global (`尊嘉金融`, `$0` comm + `$1.00/order` flat platform fee, HK SFC-regulated / PDT-exempt)** paired with zero-daemon **`AlpacaPaperExecutionAdapter`**, and **(Stage B — Target Automated Broker once Charles Schwab International approves)** pure-HTTPS **`SchwabGatewayAdapter`** (`api.schwabapi.com/trader/v1`, `$0` commission, zero local desktop gateway binary required).

### Functions & Tasks
- [x] **1. Pluggable Broker Factory, Environment Guard & `Schwab` / `Zinvest` Fee Models (`src/zy_quant/fees.py`, `config.py`, `cli.py`, `web/app.py`, `SKILL.md`)**
  - [x] Extract `FeeModelProtocol` (`estimate_leg`, `estimate_round_trip`) in `src/zy_quant/fees.py` and implement closed-form, auditable schedules:
    - **`SchwabZeroFeeModel` (Target Automated Default):** `$0.00` commission + `SELL`-side `SEC` (`max($0.01, 0.0000206 * notional)`) and `FINRA TAF` (`min($8.30, max($0.01, 0.000166 * shares))`) regulatory pass-throughs (shared with `alpaca_paper`).
    - **`ZinvestUSFeeModel` (Interim Manual Live Broker — `尊嘉金融`):** `$0.00` commission + **`$1.00/order` flat platform fee** + third-party settlement (`$0.0030/sh`) + `SELL`-side `SEC` / `TAF` pass-throughs; completely remove `FutuGatewayAdapter`, `FutuUSFeeModel`, `FutuConnectionConfig`, and `futu-api` dependency.
  - [x] Upgrade `RuntimeSettingsConfig` (`config/settings.json`, `config/settings.local.json.example`) with top-level `trd_env: "SIMULATE" | "REAL"` and `broker_provider: "schwab" | "manual_zinvest" | "alpaca_paper" | "paper_local"`:
    - `SchwabConnectionConfig`: `app_key` (`""`), `app_secret` (`""`), `callback_url` (`"https://127.0.0.1:8182"`), `account_hash` (`""`), `account_mode` (`"CASH" | "MARGIN"`), `token_path` (`"data/.schwab_tokens.json"`).
    - `AlpacaTradingConfig`: `paper_base_url` (`"https://paper-api.alpaca.markets"`), reusing `alpaca.api_key` / `alpaca.secret_key` strictly from gitignored `config/settings.local.json`.
    - **Hard Safety & Secret Guards:** Extend `AppSettings.load()` `SECURITY BLOCK` checks to `schwab.app_key` / `schwab.app_secret` / `schwab.account_hash` in tracked `config/settings.json`; hard-reject `trd_env == "REAL"` whenever `broker_provider in ("alpaca_paper", "paper_local")` so paper simulation can never write to `data/zy_quant_real.db`.
  - [x] **Decouple `BrokerExecutionAdapter` from `MarketDataAdapter`:** Update `TradingDaemon` and `ControlCenterApplication.get_sanitized_connection_status()` so execution-only adapters (`SchwabGatewayAdapter`, `ManualZinvestAdapter`, `AlpacaPaperExecutionAdapter`) are never assumed to expose `.fallback` (`YahooMarketDataAdapter`); generalize `broker_provider` / `broker_connected` / `token_expires_in_hours` telemetry across CLI & Web UI (`overview.js`) and sync `SKILL.md` Gate `G2`.
- [x] **2. `ManualZinvestAdapter` & `UTC+8` Next-Open Action Sheet (`src/zy_quant/gateway/manual_adapter.py`, `runtime/alerts.py`, `web/`, `cli.py`)**
  - [x] Support **Completed-`1d` -> `T+1` Open Execution Mode** (proven `+18%~+19.5%` net / `PF ~1.6` in 1.55Y backtest) so daily signals & Chandelier stop ratchets finalize right after `16:05 ET` close and are ready during normal **Beijing daytime/evening (`08:00–22:25 UTC+8`)**—eliminating `04:40 AM UTC+8` manual wake-ups!
  - [x] Emit structured **Daily Action Sheet** (Web Dashboard `/api/action-sheet` + Webhook/Bark notification) listing exact `BUY / SELL / MODIFY GTC STOP` tickets (`symbol`, `whole shares`, `limit/stop price`, `R-multiple`, `earnings countdown`).
  - [x] Add 1-click Web UI & CLI manual confirmation (`POST /api/manual-fill`, `zy-quant manual-fill`) to record actual Zinvest fill price, shares, and `$1.00+` fee into `StateStore` (`zy_quant_real.db`) with full stateful cash/position reconciliation.
- [x] **3. Zero-Daemon `AlpacaPaperExecutionAdapter` for Cloud `SIMULATE` (`src/zy_quant/gateway/alpaca_paper_adapter.py`)**
  - [x] Implement pure-HTTPS `BrokerExecutionAdapter` over Alpaca Trading API v2 (`/v2/account`, `/v2/positions`, `/v2/orders`) so `zy-quant` runs full 4-Phase `SIMULATE` paper execution 24/5 using existing Alpaca API keys—zero local gateway binary required.
  - [x] Support `limit` (`day`) entries/exits, whole-share `stop` (`gtc`, `extended_hours=false`) server-side protective stops, and atomic `PATCH /v2/orders/{order_id}` stop ratchets & qty reductions:
    - **Replacement-ID & `held_for_orders` Race Guards:** Capture and persist Alpaca's newly returned replacement `order_id` on `PATCH`, ignore intermediate `status="replaced"` parent events (`0` delta shares) so they never clear the swapped `broker_stop_order_id`, and confirm bounded (`<= 2.0s`) terminal/accepted status on `DELETE` / scale-out `PATCH` so immediate follow-up `LIMIT SELL` orders never fail with HTTP `40310000` (`insufficient qty available`).
- [x] **4. Pure-HTTPS `SchwabGatewayAdapter` (`src/zy_quant/gateway/schwab_adapter.py`)**
  - [x] Implement `BrokerExecutionAdapter` against **Charles Schwab Trader API v1** (`https://api.schwabapi.com/trader/v1/accounts/{accountHash}/orders`)—**zero local desktop gateway binary (`FutuOpenD` / `IB Gateway`) required**.
  - [x] **OAuth2 7-Day Refresh Token Lifecycle (`zy-quant auth schwab`):** Persist `chmod 600` gitignored `data/.schwab_tokens.json` (never tracked), auto-refresh 30-minute bearer tokens, and emit proactive renewal alerts (`<= 48h` before 7-day refresh token expiry, e.g., Sunday evening `UTC+8`) with a 10-second browser callback helper.
  - [x] **Cash & `T+1` Settlement Accounting (`get_account_summary()`):** Read `liquidationValue`, `cashBalance`, and **unreserved settled cash** (`cashBalance - unsettledCash` / `raw_settled_cash_usd` before working `DAY` `BUY` deductions so `evaluate_pure_portfolio_risk()` never double-subtracts in-flight buys).
  - [x] **Persistent `GTC STOP` & Atomic `PUT` Order Replacement:** Arm whole-share (`>= 1.0 sh`) protective stops via `orderType="STOP"`, `duration="GOOD_TILL_CANCEL"`, `session="NORMAL"`; implement `PUT /accounts/{hash}/orders/{orderId}` replacement (capturing the new `orderId` from the `Location` response header, ignoring `"REPLACED"` parent status, and enforcing live `longQuantity >= stop_qty` short-flip prevention) for Chandelier upward ratchets and `50%` pre-earnings scale-outs.
- [x] **5. Cash-Account `T+1` `GFV` Guard, Margin `PDT` Guard, Tiers (`tier_3k` / `tier_25k`) & Regression Tests (`risk/mandate_gate.py`, `backtest/engine.py`, `config/tiers.yaml`, `tests/`)**
  - [x] **Cash-Account Good Faith Violation (`GFV`) Guard (`account_mode == "CASH"`):** Wire `raw_settled_cash_usd` directly into `MandateRiskGate.check_entry()` -> `evaluate_pure_portfolio_risk()` (and track `T+1` `raw_settled_cash_usd` settlement dates in `BacktestEngine` / `PAPER-LOCAL` simulation) so unsettled same-day sale proceeds never open a new position that risks a GFV if stopped out `T+0`, while preserving unlimited PDT-free same-day stop protection on settled positions.
  - [x] **Margin-Account `< $25k` `PDT` Guard (`account_mode == "MARGIN"` & `equity < 25000`):** Track rolling 5-`ET_TZ`-trading-day round-trip day trades (`entry_date == exit_date`) and block discretionary `T+0` entries/flattens when `day_trade_count >= 3` (never blocking protective stops).
  - [x] **Calibrated `tier_3k` (Zinvest Bridge) & `tier_25k` (Schwab Standard) Profiles (`config/tiers.yaml`):** Configure `$3,000` starter tier without high-price universe starvation (`reference_equity_usd: 3000.0`, `max_concurrent_positions: 3`, **`max_position_pct: 0.36`, `max_single_equity_pct: 0.36`** so 3 slots get `~$1,080` ceiling without silent clamping, **`min_order_notional_usd: 450.0`** so `$1.00` Zinvest fee stays `<= 22 bps` per leg, and `allow_fractional_shares: false`) plus `tier_25k` (`$25,000`, 4 slots, `$0` Schwab commission).
  - [x] Deterministic offline mock tests (`tests/test_schwab_manual_and_alpaca.py`) covering `SchwabZeroFeeModel` & `ZinvestUSFeeModel`, `ManualZinvestAdapter` ledger sync, `SchwabGatewayAdapter` OAuth refresh + `PUT` `Location` replacement `order_id` + short-flip prevention, `AlpacaPaperExecutionAdapter` `PATCH` + `held_for_orders` sync, and `GFV` / `PDT` risk gates.

---

## `[P2]` Multi-Cycle (`2021–2026`) Swing Validation, `G8` Setup/Formula Ablation & Legacy De-Bloat
**Target Branch:** `feat/low-freq-swing-p2`

Validates and simplifies `zy-quant`'s swing math across full multi-regime US market cycles (**`2021` Bull, `2022` `-33%` Nasdaq Bear, `2023–2024` Recovery, and `2025–2026` AI Cycle**) on top of `[P1]`'s 4-Phase EOD pipeline and `[P1.5]`'s `Schwab` (`$0`) / `Zinvest` (`$1/order`) execution stack, strictly enforcing `SKILL.md` Gate **`G8` (Anti-Over-Engineering & Multi-Cycle A/B Gate)**.  
*(Note: Initial `2.2x 1d ATR` / `9.0%` stop decoupling, `14d` time stop, Nasdaq `BMO`/`AMC` parsing, `+14d` entry buffer, and 3-tier `PRE_EARNINGS_CUSHION` + `GTC` qty sync were already delivered in `[P1]`. While `15:45 ET` EOD-only stop ratcheting outperformed `15m` intraday ratcheting `+22.81% / PF 2.11` vs. `+17.12% / PF 1.69` on the `1.55Y` `2025–2026` window due to intraday wick choking, across the full 6-year `2021–2026` multi-cycle window (`1,483` days including `2022` Bear & `2023` Recovery) `EOD-only` (`+14.53%, PF 1.15, MaxDD 20.27%, 555 RPCs`) and `15m` (`+15.15%..+17.48%, PF 1.15..1.18, MaxDD 20.55%..20.85%, 1,456 RPCs`) are near-equal—confirming Two-Window `EOD-only` via **`G8` Occam's Reliability Tie-Breaker** for `-62%` broker modify RPCs and minimal active wake surface.)*

### Functions & Tasks
- [ ] **1. Tier Calibration & Universe Hygiene under `Schwab` (`$0`) & `Zinvest` (`$1/order`) Economics (`config/tiers.yaml`, `config/strategy.yaml`, `config/universe_100.yaml`)**
  - [ ] Re-scope `tier_1k` explicitly as **`Smoke-Test / Plumbing Tier`**; finalize `tier_3k` (`$3,000` Zinvest manual bridge tier), `tier_10k`, `tier_25k` (`$25,000` Schwab International tier), and `tier_100k` (`4–5` slots, `risk_per_trade_pct: 0.015`, `max_trades_per_week: 5`); disable legacy intraday `friday_min_cushion_r: null` in `swing_1d`.
  - [ ] Replace post-split `< $50` equities (`CMG`, `BSX`) in `config/universe_100.yaml` via objective `rebalance_universe_with_buffer()`.
- [ ] **2. Survivorship-Free `2021–2026` Data Backfill, PIT Constituents & Historical Earnings (`config/pit_universe_2021_2026.csv`, `data/cache/historical_earnings_2021_2026.json`)**
  - [ ] Cache `2021-01-01 -> 2026-11-30` split-adjusted Alpaca `1d` bars into `data/cache/market_bars.db`.
  - [ ] Populate `config/pit_universe_2021_2026.csv` for `PointInTimeUniverseFilter` (gating post-2021 IPOs/additions such as `CEG, GEV, ARM, PLTR` by true inclusion date while including 2021 incumbents that drew down in 2022 such as `PYPL, ZM, DOCU, NFLX`) to eliminate hindsight bias.
  - [ ] Seed `data/cache/historical_earnings_2021_2026.json` (`2021–2026` quarterly earnings dates + `BMO`/`AMC` timing) so 6-year walk-forward runs exercise `+14d` blackouts, `PRE_EARNINGS_CUSHION`, and `PEAD` faithfully.
- [ ] **3. `G8` Multi-Cycle Ablation Study & Challenger Indicator Gate (`src/zy_quant/strategy/signals_swing.py`, `adaptive.py`)**
  - [ ] **Entry Setup Subtraction Ablation (`2021–2026`):** Benchmark each of the 4 setups (`VCP_PIVOT_BREAKOUT`, `DAILY_PULLBACK_EMA21`, `DONCHIAN_20D_RS`, `PEAD_CONTINUATION`) individually and in minimal pairs across `2021–2026`; **delete** any setup or threshold branch that fails to improve multi-cycle `PF` / `MaxDD` net of complexity.
  - [ ] **Challenger vs. Fixed Baseline Gate (`adaptive.py`):** Evaluate candidate `compute_adaptive_vol_thresholds()` (252d rolling 80th/95th vol quantiles) and `compute_daily_efficiency_atr_mult()` (20d daily Kaufman ER Chandelier scaling) strictly as **challenger hypotheses** against fixed `SMA50/SMA200 + Breadth` and fixed `4.0x 1d ATR` Chandelier across `2021–2026`. Adopt **only** if a challenger achieves materially higher multi-cycle risk-adjusted return (`PF` & `MaxDD`); otherwise reject and keep the closed-form fixed baseline.
  - [ ] **Legacy `intraday_15m` De-Bloat Evaluation:** Confirm with operator whether legacy `intraday_15m` (`signals.py`, `daemon.run_cycle`, `BacktestEngine` 15m loop) can be retired after `[P2]` benchmark archival, further shrinking runtime/test surface.
- [ ] **4. Walk-Forward Validation & Risk X-Ray Diagnostics (`src/zy_quant/backtest/walk_forward.py`)**
  - [ ] Validate across **2021 Bull**, **2022 Nasdaq `-33%` Bear**, **2023–2024 Recovery**, and **2025–2026 AI Cycle** under `SchwabZeroFeeModel` and `ZinvestUSFeeModel` + `T+1` Cash `settled_cash_usd` rules.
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
  - [ ] `ConservativeWatchlistScorer`: Apply `veto_entry` and clamped `catalyst_score_adj` when `expires_at > now`.
  - [ ] `MandateRiskGate.check_entry()`: Reject new entries during active `macro_blackout_windows`.
  - [ ] Web Dashboard (`overview.js`): Display active Macro Blackout badges and Agent Veto reasons next to watchlist tickers.

---

## `[P5]` Dev / Prod Split Architecture (`MacBook-Air.local`), Pure-Cloud Broker HTTPS & Mesh Networking
**Target Branch:** `feat/prod-deploy-pipeline`

Decouple portable strategy development & backtesting (Dev Mac, on or off home Wi-Fi) from dedicated live/paper execution, SQLite state persistence, and Web Dashboard hosting on the personal MacBook (`zyang@MacBook-Air.local`).

### Functions & Tasks
- [ ] **Dev Machine Responsibilities (Code, Unit Tests & Anywhere Backtesting)**
  - [ ] Keep background `launchd` service stopped on Dev Mac (`./deploy/stop.sh --superkill`) so it never competes with Prod on `Schwab` / `Alpaca Paper` API or submits duplicate orders.
  - [ ] Run `.venv/bin/pytest` and `.venv/bin/zy-quant backtest` locally anywhere via primary `AlpacaMarketDataAdapter` + local `bar_cache` (zero local gateway binary dependency).
  - [ ] Configure SSH public-key auth (`ssh-copy-id zyang@MacBook-Air.local`) for frictionless LAN bootstrap and diagnostics.
- [ ] **Prod Machine Responsibilities (`zyang@MacBook-Air.local` Zero-GUI Native macOS Runtime)**
  - [ ] Add idempotent `deploy/bootstrap_prod.sh` to provision Python 3.12 `.venv`, directory layout, `config/settings.local.json` (`chmod 600`), and `launchd` pre-market `StartCalendarInterval` on `MacBook-Air.local`.
  - [ ] Host `zy-quant dashboard` + `TradingDaemon` directly over pure HTTPS (`SchwabGatewayAdapter` + `data/.schwab_tokens.json` with weekly 7-day OAuth renewal alert, or `ManualZinvestAdapter` / `AlpacaPaperExecutionAdapter` during interim bridge) and authoritative SQLite WAL ledgers (`data/zy_quant_sim.db`, `data/zy_quant_real.db`)—**zero `FutuOpenD` or `IB Gateway` desktop app needed**.
  - [ ] Configure `pmset repeat wakeorpoweron` and `deploy/start.sh` / `deploy/stop.sh` so Prod sleeps cleanly off-hours and wakes reliably before `09:20 ET`.
- [ ] **Automated Deployment via GitHub Actions Self-Hosted Runner (`.github/workflows/deploy-prod.yml`)**
  - [ ] Install and register the official GitHub Actions Self-Hosted Runner as a background `launchd` service on `zyang@MacBook-Air.local`.
  - [ ] Trigger deployment workflow on push/merge to `main` (or `prod`): run `pytest` gate -> `git fetch && git reset --hard` / `pip install -e .` (preserving gitignored `data/*.db`, `data/.schwab_tokens.json`, and `config/settings.local.json`) -> sync `deploy/com.zyquant.daemon.plist` -> hot-restart `com.zyquant.daemon` only if currently running.
- [ ] **Overlay Mesh Networking, Clash Verge Split-Routing & Secure Remote Access**
  - [ ] Install mesh networking software (**Tailscale** recommended across both Macs & mobile devices; or **Cloudflare Tunnel `--protocol http2` + Zero Trust Email OTP**).
  - [ ] Bind Prod `web.host` in `config/settings.local.json` to the private Tailscale interface IP (or `127.0.0.1` behind Tunnel).
  - [ ] **Clash Verge Split-Tunneling Rules:**
    - Route **`api.schwabapi.com` / `streamer-api.schwab.com`**, **`data.alpaca.markets` / `paper-api.alpaca.markets` / `api.alpaca.markets`**, **`query1.finance.yahoo.com` / `fc.yahoo.com`**, and **`github.com` / `actions.githubusercontent.com`** via **`PROXY`**.
    - Exclude Tailscale CGNAT subnet **`100.64.0.0/10`** from Clash Verge TUN with **Bypass LAN** enabled on both Macs.
