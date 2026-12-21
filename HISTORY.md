# zy-quant Engineering Delivery History

Archive of completed roadmap milestones, architecture upgrades, and backtest verification benchmarks moved out of `TODO.md`.

---

## 2026-11-25 — `[P0]` Real Order Execution Lifecycle & Callback State Machine
- **Branch / Commits:** `feat/futu-order-callbacks` (`2098567`, `cecc124`, merged in `412d816`)
- **Delivered Scope:**
  - Extended `OrderStatus` (`SUBMITTED`, `PARTIAL_FILLED`, `FILLED`, `CANCELLED`, `EXPIRED`, `FAILED`) and added `BrokerOrderUpdate` model (`src/zy_quant/models.py`).
  - Added idempotent SQLite schema migration on `orders` (`filled_shares`, `reconciled_shares`, `avg_fill_price`, `plan_json`) in `StateStore._init_db()` (`src/zy_quant/storage/state_store.py`).
  - Registered `ZyTradeOrderHandler(ft.TradeOrderHandlerBase)` real-time push callbacks on `OpenSecTradeContext` (`src/zy_quant/gateway/futu_adapter.py`), paired with `sync_open_orders()` polling fallback and `query_order_fee()` exact `REAL` fee lookup (auto-downgrading to `FutuUSFeeModel` on `'Unknown protocol ID'` or unsettled `$0` fees).
  - Updated `MandateRiskGate` and `TradingDaemon` for thread-safe incremental delta settlement (`delta_shares = filled_shares - reconciled_shares`), reconstructing `OpenPosition` from `orders.plan_json` only upon `dealt_qty > 0`, locking slots/cash/sector weights on in-flight `SUBMITTED / PARTIAL_FILLED` buy orders, enforcing `entry_order_ttl_seconds` (`90s`) / `exit_order_ttl_seconds` (`60s`) auto-cancellation, detecting server-side stop fills (`broker_stop_order_id`), and preserving `PAPER-LOCAL` immediate virtual execution when `acc_id == 0`.
  - Fixed `StateStore.upsert_position()` `ON CONFLICT` update clause to sync `initial_shares`, `entry_price`, and `risk_per_share` across partial-fill merges.
  - Added unit test suite `tests/test_order_lifecycle.py` (8 lifecycle scenarios passing).

---

## 2026-11-25 — `[P4]` Futu HK `T+0` Exit Governance, Progressive Chandelier & `tier_10k` Scale-Out
- **Branch / Commits:** `feat/futu-hk-t0-and-exit-tuning` (`d5a3c47`, merged in `9dc462b`)
- **Delivered Scope:**
  - Replaced non-applicable US FINRA `$25k` PDT assumption with **Futu HK SFC-regulated infinite `T+0` rules** governed by fee-to-notional economics.
  - Tightened `chandelier_atr_multiplier` (`4.2 -> 2.8`), armed breakeven+fees stop at `+1.5R`, and added progressive profit-floor lock (`profit_lock_trigger_r: 1.8`, `profit_lock_floor_ratio: 0.55`) to retain `>= 55%` of peak open excursion (`config/strategy.yaml`, `src/zy_quant/strategy/exit_models.py`).
  - Unlocked 50% partial profit scale-out at `+1.8R` in `tier_10k` (`min_scale_out_notional_usd: 1500.0` fee guard).
  - Added `ExitReason.EOD_T0_FLATTEN` defensive closing-window shield (`session_bar_num >= 25`, `15:30–16:00 ET`): cuts genuinely failing day-0 setups (`< -0.65R`) and losing Friday positions (`< -0.35R`) `T+0` before overnight/weekend gaps without churning flat consolidations.
- **Controlled 55-Day Futu Real-Data A/B Benchmark (`2026-08-25 -> 2026-11-24`, QQQ `-11.1%`):**
  - `tier_1k`: Net `-4.45%` (`-$44.48`) -> **`-0.79%` (`-$7.88`)**, Gross `-$1.78` -> **`+$35.00`**, PF `0.60 -> 0.93`, Max DD `6.73% -> 5.58%`.
  - `tier_10k`: Net `-0.71%` (`-$71.21`) -> **`+1.78%` (`+$178.20`)**, Gross `+$63.22` -> **`+$342.74`**, Win Rate `34.6% -> 52.8%`, PF `0.91 -> 1.19`, Max DD `6.30% -> 4.65%`.
  - `tier_100k`: Net `-1.43%` (`-$1,429.96`) -> **`+0.66%` (`+$661.00`)**, Gross `-$875.06` -> **`+$1,294.77`**, Win Rate `47.0% -> 51.9%`, PF `0.83 -> 1.08`, Max DD `4.33% -> 3.76%`.

---

## 2026-11-26 — `[P1]` Alpaca Market Data v2, 100-Stock Sector Universe, SQLite BarCache & Zero-Lookahead Fixes
- **Branch / Commits:** `feat/alpaca-universe` (`84d3a39`, merged in `bfd8a2e`)
- **Delivered Scope:**
  - Implemented `AlpacaMarketDataAdapter` (`src/zy_quant/gateway/alpaca_adapter.py`) with 100-symbol batch `/v2/stocks/snapshots` (`2.78s` full-pool scan, zero Futu quota), paginated split-adjusted `15m` (strictly US RTH + early-close filtered) / `1d` bars, historical `sip -> iex` fallback, and surgical head/tail delta fetching.
  - Added `HistoricalBarCache` (`src/zy_quant/storage/bar_cache.py`, `data/cache/market_bars.db`), caching `1,170,630` real bars across `112` symbols (`55D` 100-stock backtest in `0.7s`, `1.5Y` backtest in `5.3s`) and removing the 58-day ceiling in `BacktestEngine` & Web UI.
  - Expanded universe to **100 cross-sector institutional equities + 12 sector/broad ETFs** (`config/universe_100.yaml`), enforced GICS Sector Cap (`max_per_sector_in_top_n: 3`), added `PointInTimeUniverseFilter` + 85/120 buffer rebalancer (`universe_manager.py`), and wired Nasdaq `EarningsCalendarFeed` (`America/New_York` date-anchored).
  - Hardened `deploy/run_daemon.sh`, `deploy/start.sh`, `deploy/stop.sh`, and `zy-quant service` CLI (`.manual_start` flag sync, scheduled post-market auto-exit releasing `caffeinate -is`, non-blocking `sudo -n`).
  - Eliminated `[CRITICAL]` same-day `1d` close look-ahead leak via `bisect_left` across `BacktestEngine`, `IntradaySignalEngine`, and `MarketRegimeDetector` (locked by poison-bar regression test; 33/33 tests passing).
- **Key Quantitative Finding (1.17M Real Bars, Zero Look-Ahead, `2025-05 -> 2026-11`):**
  - High-frequency 15m trading (`~300 trades/yr`) suffered heavy noise & friction drag on `$5k / $10k` even under simulated IBKR `$0.35` fees (`-7.4%` / `-13.8%`), whereas **Low-Frequency Multi-Week Swing on Futu HK** (`~38 trades / 1.5Y`) delivered **`+9.87%` net on `$5k` (`PF 1.23`, DD `12.9%`), `+10.29%` net on `$10k` (`PF 1.20`, DD `11.5%`), and `+24.21%` net on unlocked 4-slot `$100k` (`PF 1.17`)**.

---

## 2026-11-29 — `[P1]` Swing Software Architecture & Phase-Driven Pipeline Redesign
- **Branch / Commits:** `feat/swing-pipeline-arch-p1` (`87ce31b..63f515f`, merged in `75bd89f`, PR `#1`)
- **Delivered Scope:**
  - **4-Phase Deterministic Daily Swing Pipeline (`src/zy_quant/runtime/pipeline.py`, `src/zy_quant/runtime/daemon.py`):** Replaced continuous `3m` intraday polling with SQLite-checkpointed `PRE_OPEN_SYNC` (`09:15–09:30 ET`), `OPEN_GAP_GUARD` (`09:30–09:50 ET`), `IDLE_GTC_ARMED`, `EOD_DECISION_WINDOW` (`close - 25m -> close`), and `POST_CLOSE_SETTLEMENT` (`close + 2m`), plus read-only off-hours `run_readonly_scan()` (`POST /api/scan`) and EOD exit retry before `COMPLETED` latching.
  - **Pluggable Swing Strategy, Regime & Ranking (`src/zy_quant/strategy/base.py`, `signals_swing.py`, `intel/regime.py`, `intel/watchlist_scorer.py`):** Added `StrategyPipelineProtocol`, `DailySwingSignalEngine` (`VCP_PIVOT_BREAKOUT`, `DAILY_PULLBACK_EMA21`, `DONCHIAN_20D_RS`, `PEAD_CONTINUATION` with `AMC` `T+1` reaction dates), `DailyRegimeDetector` (`SMA50/SMA200` + 100-stock `% > SMA50` breadth), `SwingWatchlistScorer` (`>= 10td / 14cd` earnings buffer, halted/delisted `== as_of_date` guard), and Qlib `TopkDropout`-style buffer-hold exit stepping (`BMO` `T-1` / `AMC` `T-0` 3-tier pre-earnings cushion).
  - **Futu HK Persistent `GTC STOP`, Cash Plus & Ledger Integrity (`src/zy_quant/gateway/futu_adapter.py`, `storage/state_store.py`):** Upgraded whole-share (`>= 1.0 sh`) protective stops to `TimeInForce.GTC` + `OrderType.STOP` (`fill_outside_rth=False`) with short-flip prevention across `FILLED`/historical/RPC-failed orders, partial scale-out `can_sell_qty` pre-reduction, order-ID-scoped `stop_reconciled_oid` multi-fill delta accounting, full-session `min(b.low)` client-side RTH stops for `< 1.0 sh` / `SIM-*` / unarmed lots, USD-isolated `us_cash + fund_assets` (`<= equity - market_val`) Cash Plus accounting, and non-tautological stateful `virtual_cash` reconciliation (`daily_pipeline_runs` & `daily_nav_snapshots` SQLite migrations).
  - **Dual-Clock Backtester, SIP Cache Isolation & Risk Gates (`src/zy_quant/backtest/engine.py`, `gateway/alpaca_adapter.py`, `risk/mandate_gate.py`, `risk/correlation.py`):** Added `1d` Primary Clock + `hybrid_1545` Live-Parity Clock, SIP-only `market_bars.db` write isolation (`w_end <= now - 16m`, homogeneous intraday `IEX` merge + empirical 20d `SIP/IEX` calibration, `> 0.2%` SIP split-cliff auto-resync), Principal & Open-Equity Drawdown Heat gates, 60d pairwise correlation (`open | pending_buys <= 0.75`), and watermarked `(symbol, entry_time)` `StoplossGuard` (`5` trading-day cooldown).
  - **Two-Window macOS Scheduling, CLI & Web Telemetry (`deploy/com.zyquant.daemon.plist`, `deploy/run_daemon.sh`, `web/`, `cli.py`):** Added DST-safe `09:20 ET` + `15:25 ET` two-window wakes, early-close / `< 1 sh` / `SIM-*` continuous RTH watch, `config --consolidate-local` `alpaca`/`web` key preservation, and full `swing_1d` telemetry in Web UI & `zy-quant status`.
- **Verification / Quantitative Benchmark:**
  - `47 / 47` deterministic offline `pytest` suites passing (`3.15s`), `bash -n deploy/*.sh` clean (`0` CJK characters), and 5-round independent fresh-context `Review Agent` 7-gate (`G1`–`G7`) audit passed (`VERDICT: APPROVE FOR MERGE`).
  - Verified non-vacuous (`len(trades) >= 1`) `$0.01` `00:00Z`/`05:00Z` `1d` + `15:45–16:00 ET` `15m` Poison-Bar look-ahead invariance and `< 0.3%` net return parity between `clock_mode="1d"` and `clock_mode="hybrid_1545"`.

---

## 2026-12-20 — `[P1.5]` Broker Execution Migration: Charles Schwab Trader API v1 & Alpaca Cloud Paper
- **Branch / Commits:** `feat/broker-schwab-manual-p1-5` (`5f07fbc..d367465`, merged in `f628a54`, PR `#3`)
- **Delivered Scope:**
  - **Complete Removal of Legacy Futu & Interim Manual Zinvest Stack (`G8` de-bloat):** Deleted `src/zy_quant/gateway/futu_adapter.py`, `src/zy_quant/gateway/manual_adapter.py`, `FutuUSFeeModel`, `ZinvestUSFeeModel`, `FutuConnectionConfig`, `"futu-api"` from `pyproject.toml`, manual action-sheet/fill CLI & Web routes, and `FutuOpenD` TCP probes in `deploy/start.sh`.
  - **Pure-HTTPS `SchwabGatewayAdapter` (`src/zy_quant/gateway/schwab_adapter.py`):** Full Charles Schwab Trader API v1 execution (`accounts/accountNumbers`, `accounts/{hash}`, `orders` `POST`/`PUT`/`DELETE`), `zy-quant auth schwab` local HTTPS OAuth2 listener + `chmod 600` `data/.schwab_tokens.json` persistence with non-resetting 7-day refresh-token expiry tracking (`<= 48h` warnings) & `st_mtime_ns` cross-process hot-reload, whole-share `STOP` (`GOOD_TILL_CANCEL`, `NORMAL` RTH), atomic `PUT` `Location` `orderId` handoff with `replaced_stop_oids` partial-fill child qty sync + short-flip guards, `account_hash` log redaction, and real-time `$0.00+` `REAL` balance sync.
  - **Cloud Paper & Local Simulation (`src/zy_quant/gateway/alpaca_paper_adapter.py`, `factory.py`, `fees.py`):** Added `FeeModelProtocol`, `SchwabZeroFeeModel` (`$0` comm + `SELL` `SEC`/`FINRA TAF`), `AlpacaPaperExecutionAdapter` (`PATCH` replacement ID + RTH `held_for_orders` release checks), standalone `PaperLocalExecutionAdapter`, outbound macOS `scutil --proxy` detection (`resolve_outbound_proxy_url`), and `pytest` live-token isolation.
  - **Cash `T+1` `GFV` & `< $25k` Margin `PDT` Governance + Tiers (`risk/mandate_gate.py`, `storage/state_store.py`, `config/tiers.yaml`):** Added NYSE `T+1` settlement-date tracking across weekends/holidays (`add_trading_days(trade_date, 1)`), settled-cash sizing bounds, rolling 5-`ET_TZ`-trading-day `PDT` episode guard (`MIN(exit_time)` per `(symbol, entry_time)` on `< $25k` `MARGIN`, never blocking protective stops), and calibrated `tier_3k` (`$3,000`) & `tier_25k` (`$25,000`) profiles.
- **Verification / Quantitative & Live Smoke Benchmark:**
  - `56 / 56` deterministic offline `pytest` suites passing, `bash -n deploy/*.sh` clean (`0` Chinese characters), and independent `Review Agent` 8-gate (`G1`–`G8`) audit passed (`VERDICT: APPROVE FOR MERGE`, `0` critical / `0` warning).
  - Controlled 1.55Y (`2025-05 -> 2026-11`, `1.12M` 15m + `48.9k` 1d bars) benchmark confirmed `swing_1d` under `SchwabZeroFeeModel` outperformed `intraday_15m` across all tiers (`tier_3k`: `+19.54% / PF 1.66 / DD 7.80%` vs `-8.28% / DD 22.22%`; `tier_25k`: `+21.22% / PF 1.58 / DD 8.78%` vs `-9.17% / DD 23.97%`).
  - Live end-to-end production OAuth2 + read-only API verification against Charles Schwab International (`PersonalSwingPortfolio` Production App) succeeded (`200 OK` across `/trader/v1/accounts`, `positions`, `orders`, and `/marketdata/v1/quotes`).

---

## 2026-12-21 — `[P1.8]` `SGOV` / `BIL` Idle Cash Treasury Sweep for `Schwab` Margin
- **Branch / Commits:** `feat/sgov-cash-sweep-p1-8` (`7b72eac..ce7c985`, PR `#5`)
- **Delivered Scope:**
  - **Treasury Cash-Sweep Config & Risk/Slot/Heat/GTC Isolation (`config/strategy.yaml`, `src/zy_quant/config.py`, `risk/mandate_gate.py`, `intel/regime.py`, `services/analytics.py`, `deploy/run_daemon.sh`):** Added `CashSweepConfig` (`enabled: true`, `symbol: "SGOV"`, `min_sweep_cash_usd: 500.0`, `reserve_buffer_pct: 0.02`, `require_settled_or_margin: true`, `fallback_annual_yield_pct: 0.036`, `after_tax_yield_haircut: 0.90`, `spread_per_share_usd: 0.01`) and excluded `SGOV` / `BIL` (`TREASURY_SWEEP`) from equity concurrent slots, GICS sector caps, 60d pairwise correlation, portfolio principal/drawdown heat (`0R`), trade-frequency/burst counters, market breadth (`% > SMA50`), and server-side `GTC STOP` placement/healing (`SWEEP-NO-STOP`).
  - **Deterministic `EOD_DECISION_WINDOW` Pre-Buy `T+1` Liquidation & Post-Decision Idle Cash Parking (`src/zy_quant/runtime/pipeline.py`, `runtime/daemon.py`):** Liquidates required whole shares of `>= T+1`-held `SGOV` prior to cash-short swing equity `BUY` orders on `MARGIN` accounts (`equity >= $2,000`) with immediate buying-power credit (`0` `GFV` and `0` FINRA `PDT` day trades), sweeps residual EOD cash `>= $500` (after `2%` reserve buffer) into whole shares of `SGOV` when no `SGOV` sale occurred on the same day, blocks same-day `T+0` round-trip `SGOV` churn, and backfills missed-day `highest_price` and `days_held` from post-entry causal daily bars.
  - **Conservative Causal `BacktestEngine.run_swing()` Carry (`src/zy_quant/backtest/engine.py`, `tests/test_cash_sweep_p1_8.py`):** Models `SGOV` sweep carry across `1d` and `hybrid_1545` clocks using strictly causal `SGOV` bars (`bisect_left` + `partial_1d_bar`) or the historical 3M T-Bill rate schedule, deducting `$0.01/share` (`$0.005/leg`) round-trip bid-ask spread + `SELL` regulatory pass-throughs and a `10%` NRA W-8BEN dividend withholding haircut (`0.90`).
- **Verification / Quantitative Benchmark:**
  - `59 / 59` deterministic offline `pytest` suites passing (`11.5s`), `bash -n deploy/*.sh` clean (`0` errors), and independent `code-reviewer` (`8-Gate`), `test-verifier`, `doc-reviewer`, and `prompt-reviewer` audits passed (`VERDICT: APPROVED`, `0` critical / `0` warning).
