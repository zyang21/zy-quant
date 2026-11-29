# zy-quant Active Roadmap & Engineering TODO

Active engineering backlog for `zy-quant`. Completed milestones (`[P0]`, `[P1]` Alpaca/Universe, `[P1]` Swing Pipeline Redesign, `[P4]`) are archived in [`HISTORY.md`](HISTORY.md).

---

## Priority Legend

- **`[P1.5]` Broker Execution Migration: IBKR Cash/Tiered + Alpaca Cloud Paper (Next Up)** — Replaces Mainland-restricted `FutuOpenD` / `futu-api` execution with `IBKRGatewayAdapter` (`ib_async` + `IB Gateway`, Cash account + Tiered `$0.35` min fee) for `REAL` / `IBKR_PAPER` and zero-daemon `AlpacaPaperExecutionAdapter` (`paper-api.alpaca.markets`) for instant cloud `SIMULATE`, paired with pluggable `FeeModelProtocol`, `T+1` `settledCash` GFV protection, and a `$3,000` starter profile (`tier_3k`).
- **`[P2]` Low-Frequency Swing Engine, Pre-Earnings Cushion & 2021–2026 Cross-Regime Validation** — Calibrates `1d` initial vs. trailing ATR stops, `tier_3k` / `tier_10k` / `tier_100k` sizing under IBKR Tiered friction (`~$0.37/leg`), 3-tier `BMO/AMC` "House Money" earnings governance, and macro volatility quantiles across 2021–2026.
- **`[P3]` Cross-Project SQLite Intel Contract** — Read-only schema consumption for the standalone Pre/Post-Market LLM Intel Agent project.
- **`[P5]` Dev / Prod Split Architecture, Headless `IB Gateway` & Mesh Networking** — Separates local development/backtesting from native 24/5 production execution (`IB Gateway` + `IBC` / `AlpacaPaperExecutionAdapter`) on `zyang@MacBook-Air.local` with automated GitHub Actions deployment and private remote access.

---

## `[P1.5]` Broker Execution Migration: IBKR Cash/Tiered + Alpaca Cloud Paper
**Target Branch:** `feat/broker-ibkr-alpaca-p1-5`

Eliminates the Mainland China cross-border brokerage blocker on `FutuOpenD` / `futu-api` by migrating `zy-quant` execution to **Interactive Brokers (`IBKR`, Cash Account + Tiered Commission)** for `REAL` live trading (`$3,000` HK-card funded starter capital, `~$0.37/leg` friction = `-81%` vs. Futu HK `$1.99`, `100%` exempt from FINRA `$25k` PDT under `Cash` account rules) and **Alpaca Paper Trading API** for zero-daemon cloud `SIMULATE` verification while IBKR account onboarding completes.

### Functions & Tasks
- [ ] **1. Pluggable Broker Factory, Config & `IBKRTieredUSFeeModel` (`src/zy_quant/fees.py`, `config.py`, `cli.py`, `web/app.py`)**
  - [ ] Extract `FeeModelProtocol` (`estimate_leg`, `estimate_round_trip`) in `src/zy_quant/fees.py` and implement:
    - **`IBKRTieredUSFeeModel` (New Primary Default):** Exact 2026 IBKR US Equities Tiered Schedule (`<= 300k sh/mo`: Commission `$0.0035/sh`, `min $0.35/order`, `max 1.0%` of trade value; third-party exchange/clearing pass-through `~$0.0020/sh`; Consolidated Audit Trail `CAT` `$0.0000265/sh`; FINRA `TAF` `$0.000166/sh` on `SELL` capped at `$8.30`; `SEC` fee on `SELL` `0.0000206 * notional` min `$0.01`).
    - **`AlpacaZeroFeeModel`:** `$0.00` commission + `SELL`-side `SEC` / `TAF` regulatory pass-throughs for realistic `alpaca_paper` PnL accounting; retain `FutuUSFeeModel` for historical benchmark reproducibility.
  - [ ] Upgrade `RuntimeSettingsConfig` (`config/settings.json`, `config/settings.local.json.example`) with `broker_provider: "ibkr" | "alpaca_paper" | "paper_local"` (deprecating `futu` as optional legacy):
    - `IBKRConnectionConfig`: `host` (`"127.0.0.1"`), `port` (`4002` paper / `4001` live), `client_id` (`21`), `account_id` (`""`), `account_mode` (`"CASH" | "MARGIN"`), `connect_timeout_sec` (`8.0`).
    - `AlpacaTradingConfig`: `paper_base_url` (`"https://paper-api.alpaca.markets"`), reusing `alpaca.api_key` / `alpaca.secret_key` strictly from gitignored `config/settings.local.json` (extending `AppSettings.load()` `SECURITY BLOCK` checks to any IBKR `account_id` / credentials).
  - [ ] Generalize broker status fields (`broker_provider`, `broker_connected`, keeping `futu_connected` alias for backward UI/API compatibility) across `TradingDaemon`, `pipeline.py`, `zy-quant status`, `zy-quant config --consolidate-local`, and Web UI (`overview.js`).
- [ ] **2. `IBKRGatewayAdapter` via `ib_async` (`src/zy_quant/gateway/ibkr_adapter.py`, `pyproject.toml`)**
  - [ ] Implement `BrokerExecutionAdapter` against headless `IB Gateway` / TWS (`4001` `REAL`, `4002` `SIMULATE`) with bounded non-blocking connect timeout, deterministic `client_id` isolation, and automatic reconnection across IBKR's nightly server reset window (`~23:45–00:45 ET`).
  - [ ] **Multi-Currency Cash & `T+1` Settlement Accounting (`get_account_summary()`):** Read `USD` (or base-converted) `NetLiquidation`, `TotalCashValue`, and **`SettledCash`** (`settled_cash_usd`) so HKD->USD converted Cash accounts report exact settled buying power without currency-mixing distortion.
  - [ ] **Order Lifecycle, Commission Reports & Persistent `GTC STP`:**
    - Submit RTH marketable limit orders (`LimitOrder`, `tif="DAY"`, `outsideRth=False`); bridge `orderStatusEvent`, `execDetailsEvent`, and `commissionReportEvent` into `BrokerOrderUpdate` under `_order_lock` (`delta_shares = filled_shares - reconciled_shares`), returning exact realized `CommissionReport.commission` from `query_order_fee()`.
    - Arm multi-week whole-share (`>= 1.0 sh`) protective stops via native **`StopOrder("SELL", qty, stop_price, tif="GTC", outsideRth=False)`**; support in-place `orderId` modification for upward Chandelier ratchets and partial scale-out `qty` sync, guarded against short-flips (`live_pos_qty >= stop_qty` and order not terminal) and IBKR quarterly `GTC` auto-expiry (auto-rearmed by `PRE_OPEN_SYNC` Stop-Audit Healer).
    - Route `< 1.0 sh` fractional positions (unsupported by IBKR server-side exchange `GTC STP`) cleanly through `[P1]`'s client-side RTH stop monitor.
- [ ] **3. Zero-Daemon `AlpacaPaperExecutionAdapter` for Immediate Cloud `SIMULATE` (`src/zy_quant/gateway/alpaca_paper_adapter.py`)**
  - [ ] Implement pure-HTTPS `BrokerExecutionAdapter` over Alpaca Trading API v2 (`/v2/account`, `/v2/positions`, `/v2/orders`) so `zy-quant` runs full 4-Phase `SIMULATE` paper execution 24/5 immediately using existing Alpaca API keys—zero local gateway binary required.
  - [ ] Support `limit` (`day`) entries/exits, whole-share `stop` (`gtc`, `extended_hours=false`) server-side protective stops, atomic `PATCH /v2/orders/{order_id}` stop ratchets & qty reductions (**capturing and persisting Alpaca's newly returned replacement `order_id` on `PATCH`** so `broker_stop_order_id` never goes stale!), and client-side RTH stop fallback for `< 1.0 sh` fractional orders (`day`-only on Alpaca).
- [ ] **4. Cash-Account `T+1` `GFV` Guard, Margin `PDT` Guard & `$3,000` Starter Tier (`src/zy_quant/risk/mandate_gate.py`, `config/tiers.yaml`)**
  - [ ] **Cash-Account Good Faith Violation (`GFV`) Guard (`account_mode == "CASH"`):** Enforce `order_notional_usd + pending_buy_notional_usd <= settled_cash_usd` on new entries (and track `settled_cash_usd` `T+1` settlement dates in `BacktestEngine` / `PAPER-LOCAL` simulation) so unsettled same-day sale proceeds cannot open a new position that risks a GFV if stopped out `T+0`, while preserving unlimited PDT-free same-day stop protection on settled positions.
  - [ ] **Margin-Account `< $25k` `PDT` Guard (`account_mode == "MARGIN"` & `equity < 25000`):** Track rolling 5-`ET_TZ`-trading-day round-trip day trades (`entry_date == exit_date`) and block discretionary `T+0` entries/flattens when `day_trade_count >= 3` (never blocking emergency protective stops).
  - [ ] **Add `tier_3k` Live Starter Profile (`config/tiers.yaml`):** Configure `$3,000` IBKR Cash + Tiered starter tier (`reference_equity_usd: 3000.0`, `max_concurrent_positions: 3`, `max_position_pct: 0.35` / `~$1,000` per slot = `~7.5 bps` round-trip IBKR friction, `min_order_notional_usd: 700.0`, `min_scale_out_notional_usd: 450.0`, `allow_fractional_shares: false` by default so `100%` of open positions carry server-side `GTC STP` overnight/intraday protection and allow scheduled midday sleep).
- [ ] **5. Comprehensive Unit & Lifecycle Regression Suite (`tests/test_ibkr_and_alpaca_execution.py`)**
  - [ ] Deterministic offline mock tests covering `IBKRTieredUSFeeModel` boundary math (`$0.35` min, `1%` cap, `SEC`/`TAF`/`CAT`), `IBKRGatewayAdapter` reconnect + `GTC STP` qty/price modify + short-flip prevention, `AlpacaPaperExecutionAdapter` `PATCH` replacement `order_id` handoff, and Cash-account `T+1` `settled_cash_usd` `GFV` blocking vs. settled `T+0` stop-out freedom.

---

## `[P2]` Low-Frequency Multi-Week Swing Math, BMO/AMC Earnings Cushion & 2021–2026 Validation
**Target Branch:** `feat/low-freq-swing-p2`

Calibrates strategy sizing math, `1d` initial vs. trailing ATR stops, `BMO/AMC` pre-earnings "House Money" governance, macro volatility quantiles, and survivorship-free `2021–2026` validation on top of `[P1]`'s daily swing pipeline and `[P1.5]`'s IBKR Tiered execution stack.  
*(Design note: Dropped the 60-trade Empirical Bayes win-rate estimator because ~30 trades/yr makes a 60-trade trailing window lag by 1.5–2 years across regime turns.)*

### Functions & Tasks
- [ ] **1. Decoupled `1d` Initial Stop vs. Chandelier Trail & Tier Sizing (`config/strategy.yaml`, `config/tiers.yaml`, `strategy/exit_models.py`)**
  - [ ] **Separate Initial Daily Stop from Chandelier Trail (Eliminating `max_hard_stop_pct: 4%` Clamping Collision):**
    - Initial Daily Stop: **`initial_atr_1d_multiplier: 2.2`** (`[2.0x, 2.5x] 1d ATR`), **`min_stop_pct: 0.030`**, **`max_hard_stop_pct: 0.090`** (`8.5%–10%` ceiling so a `~6%` `1d` stop at `1.5%` dollar risk sizes cleanly to `1.5% / 6% = 25%` notional—aligning with the `25%` single-stock cap without silent clamping or min-notional starvation).
    - Trailing Stop: **`breakeven_trigger_r: 1.5`**, **`chandelier_atr_1d_multiplier: 4.0`** (scaled within `[3.6x, 4.8x] 1d ATR` via `compute_daily_efficiency_atr_mult()`).
    - Swing Horizon Gates: Replace `time_stop_bars_15m: 52` with **`time_stop_trading_days: 14`** (`12–15` trading days if `< +0.25R`) and disable `friday_min_cushion_r: null`.
  - [ ] **Tier Profiles under IBKR Tiered `$0.35` Fee Economics (`config/tiers.yaml`):**
    - Re-scope `tier_1k` explicitly as **`Smoke-Test / Plumbing Tier`** (live execution/callback verification only).
    - Calibrate **`tier_3k`** (primary `$3,000` IBKR Cash live tier: 3 slots, whole-share priority for `$50–$350` universe names with optional `< 1 sh` fractional fallback on `$900+` leaders), **`tier_10k`** (3–4 slots, `min_scale_out_notional_usd: 500.0` unlocked by `$0.37` IBKR sell leg), and **`tier_100k`** (4–5 slots, `max_trades_per_week: 5`, `risk_per_trade_pct: 0.015` to eliminate bull-turn cash drag); replace post-split `< $50` tickers (`CMG`, `BSX`) in `config/universe_100.yaml`.
- [ ] **2. `BMO` vs. `AMC` Pre-Earnings "House Money" Governance & GTC Qty Sync (`intel/earnings_calendar.py`, `strategy/exit_models.py`, `runtime/daemon.py`)**
  - [ ] **Parse Nasdaq `time` Field (`BMO` vs. `AMC`) & Widen Entry Blackout to `+14d` (`10` trading days):**
    - `time-pre-market` (**BMO**) or unknown/unspecified -> evaluate on **`T-1` close (`15:35–15:50 ET`)**.
    - `time-after-hours` (**AMC**) -> evaluate on **`T-0` close (`15:35–15:50 ET`)** so Wednesday AMC reporters keep Wednesday's pre-earnings session.
  - [ ] **3-Tier `ExitReason.PRE_EARNINGS_CUSHION` + Server-Side GTC Quantity Sync:**
    - **`curr_r < +1.0R` (No Cushion):** Exit **100%** at pre-earnings close (cancel active `GTC STOP`).
    - **`+1.0R <= curr_r < +2.5R` (Moderate Cushion):** Scale out **50%** (enforcing whole-share `sell_qty >= 1` & min-notional guard) **AND immediately sync the broker server-side `GTC STOP` quantity (`IBKR` in-place `placeOrder` / `Alpaca` `PATCH` replacement ID) down to the remaining `50%` shares** on fill so an overnight gap never over-sells short!
    - **`curr_r >= +2.5R` (Deep Cushion):** Hold **100%** on house money; preserve **PEAD** (`T+1..T+5`) continuation re-entry.
  - [ ] **Historical Earnings Table (`data/cache/historical_earnings_2021_2026.json`):** Seed 2021–2026 quarterly earnings dates + `BMO`/`AMC` timing for the universe so walk-forward backtests exercise `PRE_EARNINGS_CUSHION` and `+14d` entry blackouts across all 6 years.
- [ ] **3. Macro Volatility Quantiles & Daily Efficiency Scaling (`src/zy_quant/strategy/adaptive.py`)**
  - [ ] `compute_adaptive_vol_thresholds()`: 252-day rolling 80th / 95th benchmark volatility quantile thresholds with safety clamps (`[18, 30]` Yellow, `[25, 42]` Red), integrated with `DailyRegimeDetector` (`SMA50 / SMA200` + 100-stock `% > SMA50` breadth).
  - [ ] `compute_daily_efficiency_atr_mult()`: 20-day **daily (`1d`)** Kaufman Efficiency Ratio (`ER`) scaling around the trailing Chandelier ATR multiplier (`[3.6x, 4.8x]`).
- [ ] **4. Survivorship-Free 2021–2026 PIT Universe, Risk X-Ray & Bear-Market Walk-Forward (`config/pit_universe_2021_2026.csv`, `backtest/walk_forward.py`)**
  - [ ] Populate `config/pit_universe_2021_2026.csv` for `PointInTimeUniverseFilter` (gating post-2021 IPOs/index additions such as `CEG, GEV, ARM, PLTR` by true inclusion date while including 2021 incumbents that drew down in 2022 such as `PYPL, ZM, DOCU, NFLX`) to eliminate hindsight bias.
  - [ ] Cache `2021-01-01 -> 2026-11-25` Alpaca `1d` bars and validate across **2021 Bull**, **2022 Nasdaq `-33%` Bear Market**, and **2023–2026 AI Cycle** under `IBKRTieredUSFeeModel` + `T+1` Cash settlement rules (modeling `0.0%` idle cash yield on `< $10k` IBKR tiers vs. IBKR tiered benchmark interest above `$10k` on `tier_100k`).
  - [ ] **Risk X-Ray & Cost-Sensitivity Diagnostics (inspired by `HKUDS/Vibe-Trading` Research Lab):**
    - Output **Top 5 Drawdown Episodes** (`peak_date -> trough_date -> recovery_date`, `depth_pct`, and **`max_underwater_trading_days`** including unrecovered end-of-window drawdowns) + per-holding volatility contribution.
    - Anchor external `QQQ / SPY` benchmark returns strictly to the **first evaluated session open** (excluding indicator warmup moves).
    - Include a **2x Realized Slippage & Fee Stress Replay** across Frozen Train -> Out-of-Sample -> Final Holdout folds (applying `2x` friction strictly to realized fill execution deductions while holding `ScientificExitAndSizingEngine`'s ex-ante `edge_to_fee_multiple` / `min_expectancy_r` entry gates unchanged to isolate pure cost sensitivity).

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
