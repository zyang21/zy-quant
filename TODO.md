# zy-quant Active Roadmap & Engineering TODO

Active engineering backlog for `zy-quant`. Completed milestones (`[P0]`, `[P1]` Alpaca/Universe, `[P1]` Swing Pipeline Redesign, `[P4]`) are archived in [`HISTORY.md`](HISTORY.md).

---

## Priority Legend

- **`[P1.5]` Broker Execution Migration: IBKR / Schwab / Alpaca Cloud Paper (Next Up)** — Replaces Mainland-restricted `FutuOpenD` / `futu-api` execution with `IBKRGatewayAdapter` (`ib_async` + `IB Gateway`, Cash account + Tiered `$0.35` min fee) for `REAL` / `IBKR_PAPER` and zero-daemon `AlpacaPaperExecutionAdapter` (`paper-api.alpaca.markets`) for instant cloud `SIMULATE` (extensible to Schwab Trader API), paired with `FeeModelProtocol`, `T+1` `settled_cash_usd` GFV protection in the shared pure risk kernel, and a calibrated `$3,000` starter profile (`tier_3k`).
- **`[P2]` Multi-Cycle (`2021–2026`) Swing Validation, Setup Ablation & Legacy De-Bloat** — Enforces `G8` anti-over-engineering across `2021` Bull, `2022` Bear, and `2023–2026` cycles: ablates entry setups & challenger adaptive indicators against fixed baselines (keeping only net-positive math), calibrates `tier_3k` / `tier_10k` / `tier_100k` under IBKR Tiered friction, and prunes superseded `intraday_15m` / Futu-only code paths if confirmed unused.
- **`[P3]` Cross-Project SQLite Intel Contract** — Read-only schema consumption for the standalone Pre/Post-Market LLM Intel Agent project.
- **`[P5]` Dev / Prod Split Architecture, Headless `IB Gateway` & Mesh Networking** — Separates local development/backtesting from native 24/5 production execution (`IB Gateway` + `IBC` / `AlpacaPaperExecutionAdapter`) on `zyang@MacBook-Air.local` with automated GitHub Actions deployment and private remote access.

---

## `[P1.5]` Broker Execution Migration: IBKR Cash/Tiered + Alpaca Cloud Paper
**Target Branch:** `feat/broker-ibkr-alpaca-p1-5`

Eliminates the Mainland China cross-border brokerage blocker on `FutuOpenD` / `futu-api` by migrating `zy-quant` execution to **Interactive Brokers (`IBKR`, Cash Account + Tiered Commission)** for `REAL` live trading (`$3,000` HK-card funded starter capital, `~$0.37/leg` friction = `-81%` vs. Futu HK `$1.99`, `100%` exempt from FINRA `$25k` PDT under `Cash` account rules) and **Alpaca Paper Trading API** for zero-daemon cloud `SIMULATE` verification while IBKR account onboarding completes.

### Functions & Tasks
- [ ] **1. Pluggable Broker Factory, Environment Guard & `IBKRTieredUSFeeModel` (`src/zy_quant/fees.py`, `config.py`, `cli.py`, `web/app.py`, `SKILL.md`)**
  - [ ] Extract `FeeModelProtocol` (`estimate_leg`, `estimate_round_trip`) in `src/zy_quant/fees.py` and implement closed-form, auditable schedules:
    - **`IBKRTieredUSFeeModel` (New Primary Default):** Exact 2026 IBKR US Equities Tiered Schedule (`<= 300k sh/mo`: Commission `$0.0035/sh`, `min $0.35/order`, `max 1.0%` of trade value; third-party exchange/clearing pass-through `~$0.0020/sh`; Consolidated Audit Trail `CAT` `$0.0000265/sh`; FINRA `TAF` `$0.000166/sh` on `SELL` capped at `$8.30`; `SEC` fee on `SELL` `0.0000206 * notional` min `$0.01`).
    - **`AlpacaZeroFeeModel`:** `$0.00` commission + `SELL`-side `SEC` / `TAF` regulatory pass-throughs for realistic `alpaca_paper` / `schwab` zero-commission PnL accounting; retain `FutuUSFeeModel` for historical benchmark reproducibility.
  - [ ] Upgrade `RuntimeSettingsConfig` (`config/settings.json`, `config/settings.local.json.example`) with top-level `trd_env: "SIMULATE" | "REAL"` and `broker_provider: "ibkr" | "alpaca_paper" | "paper_local"` (keeping `futu` optional legacy):
    - `IBKRConnectionConfig`: `host` (`"127.0.0.1"`), `port` (`4002` paper / `4001` live), `client_id` (`21`), `account_id` (`""`), `account_mode` (`"CASH" | "MARGIN"`), `connect_timeout_sec` (`8.0`).
    - `AlpacaTradingConfig`: `paper_base_url` (`"https://paper-api.alpaca.markets"`), reusing `alpaca.api_key` / `alpaca.secret_key` strictly from gitignored `config/settings.local.json`.
    - **Hard Safety & Secret Guards:** Extend `AppSettings.load()` `SECURITY BLOCK` checks to `ibkr.account_id` / credentials in tracked `config/settings.json`; hard-reject `trd_env == "REAL"` whenever `broker_provider in ("alpaca_paper", "paper_local")` or `ibkr.port == 4002` so paper simulation can never write to `data/zy_quant_real.db`.
  - [ ] **Decouple `BrokerExecutionAdapter` from `MarketDataAdapter`:** Update `TradingDaemon` and `ControlCenterApplication.get_sanitized_connection_status()` so execution-only adapters (`IBKRGatewayAdapter`, `AlpacaPaperExecutionAdapter`) are never assumed to expose `.fallback` (`YahooMarketDataAdapter`); generalize `broker_provider` / `broker_connected` telemetry across CLI & Web UI (`overview.js`) and sync `SKILL.md` Gate `G2`.
- [ ] **2. Thread-Safe `IBKRGatewayAdapter` via `ib_async` (`src/zy_quant/gateway/ibkr_adapter.py`, `pyproject.toml`)**
  - [ ] Implement `BrokerExecutionAdapter` against headless `IB Gateway` / TWS (`4001` `REAL`, `4002` `SIMULATE`) running `ib_async.IB` on a **dedicated background `asyncio` event-loop thread** (`asyncio.run_coroutine_threadsafe(..., self._ib_loop).result(timeout=...)`) so FastAPI threadpool / `asyncio.to_thread` callers never hit cross-thread event-loop errors, with deterministic `client_id` isolation and automatic reconnection across IBKR's nightly reset window (`~23:45–00:45 ET`).
  - [ ] **Multi-Currency Cash & `T+1` Settlement Accounting (`get_account_summary()`):** Read `USD` (or base-converted) `NetLiquidation`, `TotalCashValue`, `AvailableFunds`, and **unreserved `SettledCash`** (`raw_settled_cash_usd`, strictly before deducting open working `DAY` `BUY` orders, since `evaluate_pure_portfolio_risk()` adds `in_flight_buy_notional` + `limit_price` + entry fee directly—preventing double-subtraction on multi-slot batches), with clean fallback on IBKR Paper (`DU*`) margin-typed test accounts when simulating `account_mode == "CASH"`.
  - [ ] **Order Lifecycle, Commission Reports & Persistent `GTC STP`:**
    - Submit RTH marketable limit orders (`LimitOrder`, `tif="DAY"`, `outsideRth=False`); bridge `orderStatusEvent`, `execDetailsEvent`, and `commissionReportEvent` into `BrokerOrderUpdate` under `_order_lock` (`delta_shares = filled_shares - reconciled_shares`), returning exact realized `CommissionReport.commission` from `query_order_fee()`.
    - Arm multi-week whole-share (`>= 1.0 sh`) protective stops via native **`StopOrder("SELL", qty, stop_price, tif="GTC", outsideRth=False)`**; support in-place `orderId` modification for upward Chandelier ratchets and partial scale-out `qty` sync, guarded against short-flips (`live_pos_qty >= stop_qty` and order not terminal) and IBKR quarterly `GTC` auto-expiry (auto-rearmed by `PRE_OPEN_SYNC` Stop-Audit Healer).
    - Route `< 1.0 sh` fractional positions (unsupported by IBKR exchange `GTC STP`) through `[P1]`'s client-side RTH stop monitor.
- [ ] **3. Zero-Daemon `AlpacaPaperExecutionAdapter` for Immediate Cloud `SIMULATE` (`src/zy_quant/gateway/alpaca_paper_adapter.py`)**
  - [ ] Implement pure-HTTPS `BrokerExecutionAdapter` over Alpaca Trading API v2 (`/v2/account`, `/v2/positions`, `/v2/orders`) so `zy-quant` runs full 4-Phase `SIMULATE` paper execution 24/5 immediately using existing Alpaca API keys—zero local gateway binary required.
  - [ ] Support `limit` (`day`) entries/exits, whole-share `stop` (`gtc`, `extended_hours=false`) server-side protective stops, and atomic `PATCH /v2/orders/{order_id}` stop ratchets & qty reductions:
    - **Replacement-ID & `held_for_orders` Race Guards:** Capture and persist Alpaca's newly returned replacement `order_id` on `PATCH`, ignore intermediate `status="replaced"` parent events (`0` delta shares) so they never clear the swapped `broker_stop_order_id`, and confirm bounded (`<= 2.0s`) terminal/accepted status on `DELETE` / scale-out `PATCH` so immediate follow-up `LIMIT SELL` orders never fail with HTTP `40310000` (`insufficient qty available`).
- [ ] **4. Cash-Account `T+1` `GFV` Guard, Margin `PDT` Guard & Calibrated `tier_3k` (`src/zy_quant/risk/mandate_gate.py`, `backtest/engine.py`, `config/tiers.yaml`)**
  - [ ] **Cash-Account Good Faith Violation (`GFV`) Guard (`account_mode == "CASH"`):** Wire `raw_settled_cash_usd` directly into `MandateRiskGate.check_entry()` -> `evaluate_pure_portfolio_risk()` (and track `T+1` `raw_settled_cash_usd` settlement dates in `BacktestEngine` / `PAPER-LOCAL` simulation) so unsettled same-day sale proceeds never open a new position that risks a GFV if stopped out `T+0`, while preserving unlimited PDT-free same-day stop protection on settled positions.
  - [ ] **Margin-Account `< $25k` `PDT` Guard (`account_mode == "MARGIN"` & `equity < 25000`):** Track rolling 5-`ET_TZ`-trading-day round-trip day trades (`entry_date == exit_date`) and block discretionary `T+0` entries/flattens when `day_trade_count >= 3` (never blocking protective stops).
  - [ ] **Calibrated `tier_3k` Live Starter Profile (`config/tiers.yaml`):** Configure `$3,000` IBKR Cash + Tiered starter tier without high-price universe starvation (`reference_equity_usd: 3000.0`, `max_concurrent_positions: 3`, **`max_position_pct: 0.36`, `max_single_equity_pct: 0.36`** so 3 slots get `~$1,080` ceiling without silent `min(0.35, 0.36)` clamping, **`min_order_notional_usd: 350.0`** so 1–2 share `$350–$1,050` leaders like `MSFT, META, CAT, AMD, TSLA` size cleanly at `~10–18 bps` IBKR friction, `min_scale_out_notional_usd: 450.0`, and `allow_fractional_shares: false` by default so `100%` of positions carry server-side `GTC STP` and allow scheduled midday sleep).
- [ ] **5. Comprehensive Unit & Lifecycle Regression Suite (`tests/test_ibkr_and_alpaca_execution.py`)**
  - [ ] Deterministic offline mock tests covering `IBKRTieredUSFeeModel` boundary math (`$0.35` min, `1%` cap, `SEC`/`TAF`/`CAT`), `IBKRGatewayAdapter` thread-safe event-loop calls + reconnect + `GTC STP` qty/price modify + short-flip prevention, `AlpacaPaperExecutionAdapter` `PATCH` replacement `order_id` + `"replaced"` ignore + `held_for_orders` sync, and Cash-account `T+1` `raw_settled_cash_usd` `GFV` blocking vs. settled `T+0` stop-out freedom.

---

## `[P2]` Multi-Cycle (`2021–2026`) Swing Validation, `G8` Setup/Formula Ablation & Legacy De-Bloat
**Target Branch:** `feat/low-freq-swing-p2`

Validates and simplifies `zy-quant`'s swing math across full multi-regime US market cycles (**`2021` Bull, `2022` `-33%` Nasdaq Bear, `2023–2024` Recovery, and `2025–2026` AI Cycle**) on top of `[P1]`'s 4-Phase EOD pipeline and `[P1.5]`'s IBKR Tiered execution stack, strictly enforcing `SKILL.md` Gate **`G8` (Anti-Over-Engineering & Multi-Cycle A/B Gate)**.  
*(Note: Initial `2.2x 1d ATR` / `9.0%` stop decoupling, `14d` time stop, Nasdaq `BMO`/`AMC` parsing, `+14d` entry buffer, and 3-tier `PRE_EARNINGS_CUSHION` + `GTC` qty sync were already delivered in `[P1]`. While `15:45 ET` EOD-only stop ratcheting outperformed `15m` intraday ratcheting `+22.81% / PF 2.11` vs. `+17.12% / PF 1.69` on the `1.55Y` `2025–2026` window due to intraday wick choking, across the full 6-year `2021–2026` multi-cycle window (`1,483` days including `2022` Bear & `2023` Recovery) `EOD-only` (`+14.53%, PF 1.15, MaxDD 20.27%, 555 RPCs`) and `15m` (`+15.15%..+17.48%, PF 1.15..1.18, MaxDD 20.55%..20.85%, 1,456 RPCs`) are near-equal—confirming Two-Window `EOD-only` via **`G8` Occam's Reliability Tie-Breaker** for `-62%` broker modify RPCs and minimal active wake surface.)*

### Functions & Tasks
- [ ] **1. Tier Calibration & Universe Hygiene under IBKR `$0.35` Economics (`config/tiers.yaml`, `config/strategy.yaml`, `config/universe_100.yaml`)**
  - [ ] Re-scope `tier_1k` explicitly as **`Smoke-Test / Plumbing Tier`**; finalize `tier_3k` (`$3,000` primary live tier), `tier_10k` (`min_scale_out_notional_usd: 500.0` unlocked by `$0.37` IBKR leg), and `tier_100k` (`4–5` slots, `risk_per_trade_pct: 0.015`, `max_trades_per_week: 5`); disable legacy intraday `friday_min_cushion_r: null` in `swing_1d`.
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
  - [ ] Validate across **2021 Bull**, **2022 Nasdaq `-33%` Bear**, **2023–2024 Recovery**, and **2025–2026 AI Cycle** under `IBKRTieredUSFeeModel` + `T+1` Cash `settled_cash_usd` rules (`0.0%` idle cash yield below `$10k` on `tier_3k` vs. IBKR tiered benchmark interest above `$10k` on `tier_100k`).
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

## `[P5]` Dev / Prod Split Architecture (`MacBook-Air.local`), Headless `IB Gateway` & Mesh Networking
**Target Branch:** `feat/prod-deploy-pipeline`

Decouple portable strategy development & backtesting (Dev Mac, on or off home Wi-Fi) from dedicated live/paper execution, SQLite state persistence, and Web Dashboard hosting on the personal MacBook (`zyang@MacBook-Air.local`).

### Functions & Tasks
- [ ] **Dev Machine Responsibilities (Code, Unit Tests & Anywhere Backtesting)**
  - [ ] Keep background `launchd` service stopped on Dev Mac (`./deploy/stop.sh --superkill`) so it never collides with Prod on `IB Gateway` `client_id` / Alpaca Paper API or submits duplicate orders.
  - [ ] Run `.venv/bin/pytest` and `.venv/bin/zy-quant backtest` locally anywhere via primary `AlpacaMarketDataAdapter` + local `bar_cache` (zero broker gateway dependency).
  - [ ] Configure SSH public-key auth (`ssh-copy-id zyang@MacBook-Air.local`) for frictionless LAN bootstrap and diagnostics.
- [ ] **Prod Machine Responsibilities (`zyang@MacBook-Air.local` Native macOS Runtime)**
  - [ ] Add idempotent `deploy/bootstrap_prod.sh` to provision Python 3.12 `.venv`, directory layout, `config/settings.local.json` (`chmod 600`), and `launchd` pre-market `StartCalendarInterval` on `MacBook-Air.local`.
  - [ ] Host headless **`IB Gateway` + `IBC`** (auto-restart across nightly IBKR resets, single Sunday/Monday IB Key mobile 2FA tap; or zero-daemon `AlpacaPaperExecutionAdapter` during cloud paper validation), `zy-quant dashboard` + `TradingDaemon`, and authoritative SQLite WAL ledgers (`data/zy_quant_sim.db`, `data/zy_quant_real.db`), plus live US market-hours smoke test of order callbacks & `GTC STP` lifecycle.
  - [ ] Configure `pmset repeat wakeorpoweron` and `deploy/start.sh` / `deploy/stop.sh` so Prod sleeps cleanly off-hours and wakes reliably before `09:20 ET`.
- [ ] **Automated Deployment via GitHub Actions Self-Hosted Runner (`.github/workflows/deploy-prod.yml`)**
  - [ ] Install and register the official GitHub Actions Self-Hosted Runner as a background `launchd` service on `zyang@MacBook-Air.local`.
  - [ ] Trigger deployment workflow on push/merge to `main` (or `prod`): run `pytest` gate -> `git fetch && git reset --hard` / `pip install -e .` (preserving gitignored `data/*.db` and `config/settings.local.json`) -> sync `deploy/com.zyquant.daemon.plist` -> hot-restart `com.zyquant.daemon` only if currently running.
- [ ] **Overlay Mesh Networking, Clash Verge Split-Routing & Secure Remote Access**
  - [ ] Install mesh networking software (**Tailscale** recommended across both Macs & mobile devices; or **Cloudflare Tunnel `--protocol http2` + Zero Trust Email OTP**).
  - [ ] Bind Prod `web.host` in `config/settings.local.json` to the private Tailscale interface IP (or `127.0.0.1` behind Tunnel).
  - [ ] **Clash Verge Split-Tunneling Rules:**
    - Route **`IB Gateway` (`*.ibkr.com` / `hdc1.ibllc.com` HK gateway)** via **`DIRECT`** (or pinned low-latency HK node if ISP throttles) on `MacBook-Air.local`.
    - Route **`data.alpaca.markets` / `paper-api.alpaca.markets` / `api.alpaca.markets`**, **`query1.finance.yahoo.com` / `fc.yahoo.com`**, and **`github.com` / `actions.githubusercontent.com`** via **`PROXY`**.
    - Exclude Tailscale CGNAT subnet **`100.64.0.0/10`** from Clash Verge TUN with **Bypass LAN** enabled on both Macs.
