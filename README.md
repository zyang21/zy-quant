# zy-quant

Resilient US Equities Daily Swing Quantitative Trading System built for **Charles Schwab Trader API v1** (`$0` commission, pure HTTPS REST + OAuth2) and **Alpaca Market Data v2**, with zero local desktop gateway binaries, SQLite WAL crash-recovery, Cash `T+1` `GFV` & `< $25k` Margin `PDT` risk governance, and multi-tier capital profiles (`$3,000` -> `$25,000` -> `$100,000`).

## Core 4-Phase Daily Swing Pipeline (`src/zy_quant/runtime/pipeline.py`)

1. **`PRE_OPEN_SYNC` (`09:15–09:30 ET`):** Reconciles broker holdings & open orders, backfills `T-1` `1d` bars into `HistoricalBarCache`, refreshes Nasdaq `BMO`/`AMC` earnings (`+14d` window), checks Schwab 7-day OAuth token expiry (`<= 48h` alert), and heals missing whole-share `GTC STOP` orders.
2. **`OPEN_GAP_GUARD` (`09:30–09:50 ET`):** Reconciles opening-auction `STOP` fills and monitors `< 1.0 sh` fractional client-side stops before entering low-power `IDLE_GTC_ARMED` watch.
3. **`EOD_DECISION_WINDOW` (`15:35–16:00 ET` normal / `12:35–13:00 ET` early-close):** Builds zero-lookahead causal `partial_1d_bar`s -> evaluates `QQQ`/`SPY` `SMA50`/`SMA200` + 100-stock breadth regime -> steps 3-tier `BMO`/`AMC` Pre-Earnings Cushion & Chandelier `4.0x 1d ATR` ratchets -> ranks top RS swing setups under Portfolio Heat (`<= 6%`), 60d Correlation (`<= 0.75`), and `T+1` `settledCash` `GFV` gates.
4. **`POST_CLOSE_SETTLEMENT` (`16:02–16:20 ET`):** Cancels dangling `DAY` orders, verifies `100%` overnight `GTC STOP` coverage and stateful ledger arithmetic, records daily NAV snapshots, and releases `caffeinate -is`.

## Account Tiers (`config/tiers.yaml`)

| Tier | Capital | Max Slots | Target Broker / Style | Protective Exit Mode |
| :--- | :--- | :--- | :--- | :--- |
| `tier_3k` | `$3,000` | `3` (`<= 36%/slot`) | Starter Cash Swing / Manual Zinvest Bridge | Whole-Share Server `GTC STOP` + Chandelier |
| `tier_10k` | `$10,000` | `3` | Multi-Slot Swing + `50%` Scale-Out | `50%` Scale-Out + `50%` Chandelier |
| `tier_25k` | `$25,000` | `4` (`<= 25%/slot`) | Charles Schwab International Standard (`$0` comm) | Server `GTC STOP` + `BMO`/`AMC` House Money |
| `tier_100k` | `$100,000` | `6` (`<= 40%/sector`) | Institutional Multi-Position Swing | Server `GTC STOP` + Progressive Chandelier |

## Configuration (`config/settings.json` + `config/settings.local.json`)

Non-secret runtime settings live in tracked `config/settings.json`. Credentials (`schwab.app_key`, `schwab.app_secret`, `alpaca.api_key`, `alpaca.secret_key`) live **exclusively** in gitignored `config/settings.local.json` (`chmod 600`), and Schwab OAuth tokens live in gitignored `data/.schwab_tokens.json` (`chmod 600`).

## CLI & Web Terminal Quickstart

```bash
# Run offline unit & regression suite
.venv/bin/pytest -v

# Authenticate Charles Schwab OAuth2 (7-day refresh token stored chmod 600 in data/.schwab_tokens.json)
.venv/bin/zy-quant auth schwab

# Inspect live market regime, portfolio NAV, watchlist & open positions
.venv/bin/zy-quant status

# Generate UTC+8-friendly completed-1d -> T+1 Open manual action sheet & record manual fills
.venv/bin/zy-quant action-sheet
.venv/bin/zy-quant manual-fill --symbol NVDA --side BUY --shares 5 --price 168.50 --stop 157.20

# Run Dual-Clock (`1d` / `hybrid_1545`) fee-accurate backtest
.venv/bin/zy-quant backtest --tier tier_25k --days 365

# Launch 3-Page Web Trading Terminal (http://127.0.0.1:8088)
.venv/bin/zy-quant dashboard
```
