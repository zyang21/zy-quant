# zy-quant Active Roadmap & Engineering TODO

Active engineering backlog for `zy-quant`. Completed milestones (`[P0]`, `[P1]` Alpaca/Universe, `[P1]` Swing Pipeline Redesign, `[P4]`) are archived in [`HISTORY.md`](HISTORY.md).

---

## Priority Legend

- **`[P2]` Low-Frequency Swing Engine, Pre-Earnings Cushion & 2021–2026 Cross-Regime Validation (Next Up)** — Transitions core strategy math, tier sizing, 3-tier "House Money" earnings governance, and macro volatility quantiles to multi-week institutional swing on Futu HK, validated across 2021–2026.
- **`[P3]` Cross-Project SQLite Intel Contract** — Read-only schema consumption for the standalone Pre/Post-Market LLM Intel Agent project.
- **`[P5]` Dev / Prod Split Architecture, Self-Hosted CI/CD & Mesh Networking** — Separates local development/backtesting from native 24/5 production execution on `zyang@MacBook-Air.local` with automated GitHub Actions deployment and private remote access.

---

## `[P2]` Low-Frequency Multi-Week Swing Math, BMO/AMC Earnings Cushion & 2021–2026 Validation
**Target Branch:** `feat/low-freq-swing-p2`

Calibrates strategy sizing math, `1d` initial vs. trailing ATR stops, `BMO/AMC` pre-earnings "House Money" governance, macro volatility quantiles, and survivorship-free `2021–2026` validation on top of `[P1]`'s daily swing pipeline.  
*(Design note: Dropped the 60-trade Empirical Bayes win-rate estimator because ~30 trades/yr makes a 60-trade trailing window lag by 1.5–2 years across regime turns.)*

### Functions & Tasks
- [ ] **1. Decoupled `1d` Initial Stop vs. Chandelier Trail & Tier Sizing (`config/strategy.yaml`, `config/tiers.yaml`, `strategy/exit_models.py`)**
  - [ ] **Separate Initial Daily Stop from Chandelier Trail (Eliminating `max_hard_stop_pct: 4%` Clamping Collision):**
    - Initial Daily Stop: **`initial_atr_1d_multiplier: 2.2`** (`[2.0x, 2.5x] 1d ATR`), **`min_stop_pct: 0.030`**, **`max_hard_stop_pct: 0.090`** (`8.5%–10%` ceiling so a `~6%` `1d` stop at `1.5%` dollar risk sizes cleanly to `1.5% / 6% = 25%` notional—aligning with the `25%` single-stock cap without silent clamping or `$2,500` min-notional starvation).
    - Trailing Stop: **`breakeven_trigger_r: 1.5`**, **`chandelier_atr_1d_multiplier: 4.0`** (scaled within `[3.6x, 4.8x] 1d ATR` via `compute_daily_efficiency_atr_mult()`).
    - Swing Horizon Gates: Replace `time_stop_bars_15m: 52` with **`time_stop_trading_days: 14`** (`12–15` trading days if `< +0.25R`) and disable `friday_min_cushion_r: null`.
  - [ ] **Tier Profiles (`config/tiers.yaml`):**
    - Re-scope `tier_1k` explicitly as **`Smoke-Test / Plumbing Tier`** (live execution/callback verification only).
    - Configure `tier_5k`, `tier_10k` (3 slots, `<1 sh` fractional enabled on `$900+` leaders with client-side RTH stop fallback), and `tier_100k` (4–5 slots, `max_trades_per_week: 5`, `risk_per_trade_pct: 0.015` to eliminate bull-turn cash drag); replace post-split `< $50` tickers (`CMG`, `BSX`) in `config/universe_100.yaml`.
- [ ] **2. `BMO` vs. `AMC` Pre-Earnings "House Money" Governance & GTC Qty Sync (`intel/earnings_calendar.py`, `strategy/exit_models.py`, `runtime/daemon.py`)**
  - [ ] **Parse Nasdaq `time` Field (`BMO` vs. `AMC`) & Widen Entry Blackout to `+14d` (`10` trading days):**
    - `time-pre-market` (**BMO**) or unknown/unspecified -> evaluate on **`T-1` close (`15:35–15:50 ET`)**.
    - `time-after-hours` (**AMC**) -> evaluate on **`T-0` close (`15:35–15:50 ET`)** so Wednesday AMC reporters keep Wednesday's pre-earnings session.
  - [ ] **3-Tier `ExitReason.PRE_EARNINGS_CUSHION` + Server-Side GTC Quantity Sync:**
    - **`curr_r < +1.0R` (No Cushion):** Exit **100%** at pre-earnings close (cancel active `GTC STOP`).
    - **`+1.0R <= curr_r < +2.5R` (Moderate Cushion):** Scale out **50%** (enforcing whole-share `sell_qty >= 1` & min-notional guard) **AND immediately `modify_order` the Futu server-side `GTC STOP` quantity down to the remaining `50%` shares** on fill so an overnight gap never over-sells short!
    - **`curr_r >= +2.5R` (Deep Cushion):** Hold **100%** on house money; preserve **PEAD** (`T+1..T+5`) continuation re-entry.
  - [ ] **Historical Earnings Table (`data/cache/historical_earnings_2021_2026.json`):** Seed 2021–2026 quarterly earnings dates + `BMO`/`AMC` timing for the universe so walk-forward backtests exercise `PRE_EARNINGS_CUSHION` and `+14d` entry blackouts across all 6 years.
- [ ] **3. Macro Volatility Quantiles & Daily Efficiency Scaling (`src/zy_quant/strategy/adaptive.py`)**
  - [ ] `compute_adaptive_vol_thresholds()`: 252-day rolling 80th / 95th benchmark volatility quantile thresholds with safety clamps (`[18, 30]` Yellow, `[25, 42]` Red), integrated with `DailyRegimeDetector` (`SMA50 / SMA200` + 100-stock `% > SMA50` breadth).
  - [ ] `compute_daily_efficiency_atr_mult()`: 20-day **daily (`1d`)** Kaufman Efficiency Ratio (`ER`) scaling around the trailing Chandelier ATR multiplier (`[3.6x, 4.8x]`).
- [ ] **4. Survivorship-Free 2021–2026 PIT Universe, Risk X-Ray & Bear-Market Walk-Forward (`config/pit_universe_2021_2026.csv`, `backtest/walk_forward.py`)**
  - [ ] Populate `config/pit_universe_2021_2026.csv` for `PointInTimeUniverseFilter` (gating post-2021 IPOs/index additions such as `CEG, GEV, ARM, PLTR` by true inclusion date while including 2021 incumbents that drew down in 2022 such as `PYPL, ZM, DOCU, NFLX`) to eliminate hindsight bias.
  - [ ] Cache `2021-01-01 -> 2026-11-25` Alpaca `1d` bars and validate across **2021 Bull**, **2022 Nasdaq `-33%` Bear Market**, and **2023–2026 AI Cycle**, reporting both pure equity return and total return inclusive of `~4.0%` Futu HK USD Cash Plus (`idle_cash_apy`) sweep.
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

## `[P5]` Dev / Prod Split Architecture (`MacBook-Air.local`), Self-Hosted Runner & Mesh Networking
**Target Branch:** `feat/prod-deploy-pipeline`

Decouple portable strategy development & backtesting (Dev Mac, on or off home Wi-Fi) from dedicated live/paper execution, SQLite state persistence, and Web Dashboard hosting on the personal MacBook (`zyang@MacBook-Air.local`).

### Functions & Tasks
- [ ] **Dev Machine Responsibilities (Code, Unit Tests & Anywhere Backtesting)**
  - [ ] Keep background `launchd` service stopped on Dev Mac (`./deploy/stop.sh`) so it never competes with Prod for `FutuOpenD` connections or submits duplicate orders.
  - [ ] Run `.venv/bin/pytest` and `.venv/bin/zy-quant backtest` locally anywhere via primary `AlpacaMarketDataAdapter` + local `bar_cache` (zero `FutuOpenD` dependency).
  - [ ] Configure SSH public-key auth (`ssh-copy-id zyang@MacBook-Air.local`) for frictionless LAN bootstrap and diagnostics.
- [ ] **Prod Machine Responsibilities (`zyang@MacBook-Air.local` Native macOS Runtime)**
  - [ ] Add idempotent `deploy/bootstrap_prod.sh` to provision Python 3.12 `.venv`, directory layout, `config/settings.local.json` (`chmod 600`), and `launchd` pre-market `StartCalendarInterval` on `MacBook-Air.local`.
  - [ ] Host `FutuOpenD`, `zy-quant dashboard` + `TradingDaemon`, and authoritative SQLite WAL ledgers (`data/zy_quant_sim.db`, `data/zy_quant_real.db`), plus live US market-hours smoke test of `[P0]` order callbacks on Futu `SIMULATE` sub-account.
  - [ ] Configure `pmset repeat wakeorpoweron` and `deploy/start.sh` / `deploy/stop.sh` so Prod sleeps cleanly off-hours and wakes reliably before `09:20 ET`.
- [ ] **Automated Deployment via GitHub Actions Self-Hosted Runner (`.github/workflows/deploy-prod.yml`)**
  - [ ] Install and register the official GitHub Actions Self-Hosted Runner as a background `launchd` service on `zyang@MacBook-Air.local`.
  - [ ] Trigger deployment workflow on push/merge to `main` (or `prod`): run `pytest` gate -> `git fetch && git reset --hard` / `pip install -e .` (preserving gitignored `data/*.db` and `config/settings.local.json`) -> sync `deploy/com.zyquant.daemon.plist` -> hot-restart `com.zyquant.daemon` only if currently running.
- [ ] **Overlay Mesh Networking, Clash Verge Split-Routing & Secure Remote Access**
  - [ ] Install mesh networking software (**Tailscale** recommended across both Macs & mobile devices; or **Cloudflare Tunnel `--protocol http2` + Zero Trust Email OTP**).
  - [ ] Bind Prod `web.host` in `config/settings.local.json` to the private Tailscale interface IP (or `127.0.0.1` behind Tunnel).
  - [ ] **Clash Verge Split-Tunneling Rules:**
    - Route **富途牛牛 / `FutuOpenD`** strictly via **`DIRECT`** on `MacBook-Air.local`.
    - Route **`data.alpaca.markets` / `api.alpaca.markets`**, **`query1.finance.yahoo.com` / `fc.yahoo.com`**, and **`github.com` / `actions.githubusercontent.com`** via **`PROXY`**.
    - Exclude Tailscale CGNAT subnet **`100.64.0.0/10`** from Clash Verge TUN with **Bypass LAN** enabled on both Macs.
