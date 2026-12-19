from __future__ import annotations

import json
import os
import shutil
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest
from fastapi.testclient import TestClient

from zy_quant.backtest.engine import BacktestEngine
from zy_quant.cli import QuantCLI
from zy_quant.config import AlpacaDataConfig, AlpacaTradingConfig, AppSettings, SchwabConnectionConfig
from zy_quant.fees import SchwabZeroFeeModel, ZinvestUSFeeModel, build_fee_model_for_provider
from zy_quant.gateway.alpaca_paper_adapter import AlpacaPaperExecutionAdapter
from zy_quant.gateway.base import MarketDataAdapter
from zy_quant.gateway.factory import create_broker_gateway
from zy_quant.gateway.manual_adapter import (
    ManualZinvestAdapter,
    build_next_open_action_sheet,
    record_manual_execution_fill,
)
from zy_quant.gateway.schwab_adapter import SchwabGatewayAdapter
from zy_quant.intel.market_hours import ET_TZ, add_trading_days
from zy_quant.models import (
    Bar,
    BrokerOrderUpdate,
    OpenPosition,
    OrderSide,
    OrderStatus,
    PositionPlan,
    QuoteSnapshot,
    SetupType,
)
from zy_quant.risk.mandate_gate import MandateRiskGate, evaluate_pure_portfolio_risk
from zy_quant.runtime.daemon import TradingDaemon
from zy_quant.storage.state_store import StateStore
from zy_quant.web.app import ControlCenterApplication, app


class _StaticDailyAdapter(MarketDataAdapter):
    def __init__(self, bars_1d: Dict[str, List[Bar]], bars_15m: Dict[str, List[Bar]] | None = None) -> None:
        self.bars_1d = bars_1d
        self.bars_15m = bars_15m or {}

    def has_credentials(self) -> bool:
        return True

    def get_bars_batch(self, symbols: List[str], timeframe: str = "1d", days: int = 300, **_: Any) -> Dict[str, List[Bar]]:
        src = self.bars_1d if timeframe == "1d" else self.bars_15m
        return {s: list(src.get(s, [])) for s in symbols}

    def get_bars(self, symbol: str, timeframe: str = "1d", days: int = 300) -> List[Bar]:
        src = self.bars_1d if timeframe == "1d" else self.bars_15m
        return list(src.get(symbol, []))

    def get_quote(self, symbol: str) -> QuoteSnapshot | None:
        blist = self.bars_1d.get(symbol, [])
        if not blist:
            return None
        px = blist[-1].close
        return QuoteSnapshot(symbol, px, px - 0.02, px + 0.02, 1_500_000_000.0, blist[-1].timestamp)

    def get_capital_flow(self, symbol: str) -> None:
        return None

    def get_vix_level(self) -> float:
        return 16.5


def _make_uptrend_universe_1d(end_session_d: datetime, num_days: int = 270) -> Dict[str, List[Bar]]:
    out: Dict[str, List[Bar]] = {"QQQ": [], "SPY": [], "NVDA": [], "MSFT": []}
    cur = end_session_d.astimezone(ET_TZ).date()
    dates = [add_trading_days(cur, -(num_days - 1 - i)) for i in range(num_days)]
    for i, d in enumerate(dates):
        ts = datetime(d.year, d.month, d.day, 5, 0, tzinfo=timezone.utc)
        q_px = 420.0 + i * 0.30
        s_px = 500.0 + i * 0.25
        m_px = 380.0 + i * 0.45
        # Construct textbook Stage-2 VCP contraction (`atr_5 <= 0.90 * atr_20`) + high-RVOL breakout on final bar for NVDA
        if i < num_days - 21:
            n_px = 90.0 + i * 0.28
            n_hi, n_lo, n_op, n_vol = n_px + 2.8, n_px - 2.6, n_px - 0.5, 30_000_000.0
        elif i < num_days - 6:
            n_px = 162.0 + (i - (num_days - 21)) * 0.25
            n_hi, n_lo, n_op, n_vol = n_px + 3.2, n_px - 3.0, n_px - 0.4, 28_000_000.0
        elif i < num_days - 1:
            n_px = 166.0 + ((i % 2) * 0.3)
            n_hi, n_lo, n_op, n_vol = n_px + 1.0, n_px - 1.0, n_px - 0.2, 22_000_000.0
        else:
            n_px = 171.5
            n_hi, n_lo, n_op, n_vol = 172.0, 166.5, 167.0, 68_000_000.0
        out["QQQ"].append(Bar("QQQ", ts, q_px - 1.2, q_px + 1.8, q_px - 1.8, q_px, 40_000_000.0))
        out["SPY"].append(Bar("SPY", ts, s_px - 1.0, s_px + 1.5, s_px - 1.5, s_px, 50_000_000.0))
        out["NVDA"].append(Bar("NVDA", ts, n_op, n_hi, n_lo, n_px, n_vol))
        out["MSFT"].append(Bar("MSFT", ts, m_px - 2.0, m_px + 2.8, m_px - 2.6, m_px, 25_000_000.0))
    return out


def test_schwab_and_zinvest_fee_models_and_security_environment_guards(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    schwab_fm = SchwabZeroFeeModel(default_slippage_bps=0.0)
    buy_s = schwab_fm.estimate_leg(10, 150.0, OrderSide.BUY)
    sell_s = schwab_fm.estimate_leg(10, 150.0, OrderSide.SELL)
    assert buy_s.hard_fee_usd == 0.0
    assert sell_s.commission_usd == 0.0
    assert sell_s.regulatory_sec_fee_usd == round(max(0.01, 0.0000206 * 1500.0), 5)
    assert sell_s.settlement_fee_usd == 0.01  # FINRA TAF $0.01 floor on 10 shares

    # TAF $8.30 cap on massive share counts
    huge_sell = schwab_fm.estimate_leg(100_000, 10.0, OrderSide.SELL)
    assert round(huge_sell.settlement_fee_usd, 2) == 8.30

    zinvest_fm = ZinvestUSFeeModel(default_slippage_bps=0.0)
    z_buy = zinvest_fm.estimate_leg(10, 100.0, OrderSide.BUY)
    z_sell = zinvest_fm.estimate_leg(10, 100.0, OrderSide.SELL)
    assert z_buy.platform_fee_usd == 1.00
    assert round(z_buy.hard_fee_usd, 4) == 1.03  # $1.00 platform + $0.03 settlement
    assert z_sell.hard_fee_usd > z_buy.hard_fee_usd  # Includes SELL SEC + TAF

    assert isinstance(build_fee_model_for_provider("schwab"), SchwabZeroFeeModel)
    assert isinstance(build_fee_model_for_provider("alpaca_paper"), SchwabZeroFeeModel)
    assert isinstance(build_fee_model_for_provider("manual_zinvest"), ZinvestUSFeeModel)

    # Verify tier_3k and tier_25k calibration
    root_settings = AppSettings.load()
    t3k = root_settings.tiers_cfg.get_active("tier_3k")
    t25k = root_settings.tiers_cfg.get_active("tier_25k")
    assert t3k.reference_equity_usd == 3000.0
    assert t3k.max_concurrent_positions == 3
    assert t3k.max_position_pct == 0.36 and t3k.max_single_equity_pct == 0.36
    assert t3k.allow_fractional_shares is False
    assert t25k.reference_equity_usd == 25000.0 and t25k.max_concurrent_positions == 4

    # SECURITY BLOCK: Schwab secrets in tracked settings.json must raise ValueError
    cfg_dir = tmp_path / "config"
    shutil.copytree(root_settings.root_dir / "config", cfg_dir)
    (cfg_dir / "settings.local.json").unlink(missing_ok=True)
    tracked_path = cfg_dir / "settings.json"
    bad_tracked = json.loads(tracked_path.read_text(encoding="utf-8"))
    bad_tracked["schwab"]["app_secret"] = "LEAKED_SCHWAB_SECRET"
    tracked_path.write_text(json.dumps(bad_tracked), encoding="utf-8")
    with pytest.raises(ValueError, match="SECURITY BLOCK"):
        AppSettings.load(tmp_path)

    # ENVIRONMENT BLOCK: paper-only broker_provider with trd_env='REAL' must raise ValueError
    clean_tracked = json.loads((root_settings.root_dir / "config" / "settings.json").read_text(encoding="utf-8"))
    tracked_path.write_text(json.dumps(clean_tracked), encoding="utf-8")
    (cfg_dir / "settings.local.json").write_text(
        json.dumps({"trd_env": "REAL", "broker_provider": "alpaca_paper"}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="ENVIRONMENT BLOCK"):
        AppSettings.load(tmp_path)

    # CLI secret masking & consolidate-local preservation for Schwab + Alpaca
    (cfg_dir / "settings.local.json").write_text(
        json.dumps(
            {
                "trd_env": "REAL",
                "broker_provider": "schwab",
                "schwab": {"app_key": "SCHWABKEY99", "app_secret": "TOPSECRET99", "account_hash": "HASH987654"},
                "alpaca": {"api_key": "PKALPACA88", "secret_key": "SKALPACA88"},
            }
        ),
        encoding="utf-8",
    )
    cli = QuantCLI(AppSettings.load(tmp_path))
    cli.run_config_show(consolidate_local=True)
    out = capsys.readouterr().out
    assert "TOPSECRET99" not in out and "SKALPACA88" not in out and "HASH987654" not in out
    assert "SCHW***99" in out and "HAS***54" in out


def test_schwab_oauth_7d_token_lifecycle_settled_cash_put_replacement_and_short_flip_guard(
    tmp_path: Path,
) -> None:
    seen_requests: List[tuple[str, str, Any]] = []
    state: Dict[str, Any] = {
        "held_nvda": 10.0,
        "stop_status": "WORKING",
        "stop_filled_qty": 0.0,
        "stop_qty": 10.0,
        "stop_price": 135.0,
    }

    def schwab_mock(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        body_txt = req.content.decode("utf-8") if req.content else ""
        seen_requests.append((req.method, path, body_txt))

        if path == "/v1/oauth/token":
            if "grant_type=authorization_code" in body_txt:
                # Verify `%40` in redirect URL was URL-decoded to `@` before posting!
                assert "code=C0.b2b.test%40" in body_txt or "C0.b2b.test@" in httpx.QueryParams(body_txt).get("code", "")
                assert httpx.QueryParams(body_txt).get("code") == "C0.b2b.test@"
                return httpx.Response(200, json={"access_token": "AT_INIT", "refresh_token": "RT_7DAY", "expires_in": 1800})
            if "grant_type=refresh_token" in body_txt:
                return httpx.Response(200, json={"access_token": "AT_REFRESHED", "expires_in": 1800})

        if path == "/trader/v1/accounts/accountNumbers":
            return httpx.Response(200, json=[{"accountNumber": "12345678", "hashValue": "ENC_HASH_ABC"}])

        if path == "/trader/v1/accounts/ENC_HASH_ABC":
            if req.url.params.get("fields") == "positions":
                pos_list = (
                    [{"instrument": {"symbol": "NVDA", "assetType": "EQUITY"}, "longQuantity": state["held_nvda"], "averageLongPrice": 145.0, "marketValue": state["held_nvda"] * 150.0}]
                    if state["held_nvda"] > 0
                    else []
                )
                return httpx.Response(200, json={"securitiesAccount": {"type": "CASH", "positions": pos_list}})
            # Cash account with $3,000 total cash, $1,000 unsettled T+0 sale proceeds, and $500 working BUY reserve
            return httpx.Response(
                200,
                json={
                    "securitiesAccount": {
                        "type": "CASH",
                        "currentBalances": {
                            "liquidationValue": 4500.0,
                            "cashBalance": 3000.0,
                            "unsettledCash": 1000.0,
                            "cashAvailableForTrading": 1500.0,
                        },
                    }
                },
            )

        if path == "/trader/v1/accounts/ENC_HASH_ABC/orders" and req.method == "POST":
            payload = json.loads(body_txt)
            oid = "9001" if payload["orderType"] == "STOP" else "8001"
            return httpx.Response(201, headers={"Location": f"https://api.schwabapi.com/trader/v1/accounts/ENC_HASH_ABC/orders/{oid}"})

        if path == "/trader/v1/accounts/ENC_HASH_ABC/orders/9001" and req.method == "GET":
            return httpx.Response(
                200,
                json={
                    "orderId": 9001,
                    "status": state["stop_status"],
                    "quantity": state["stop_qty"],
                    "filledQuantity": state["stop_filled_qty"],
                    "stopPrice": state["stop_price"],
                    "orderLegCollection": [{"instruction": "SELL", "quantity": state["stop_qty"], "instrument": {"symbol": "NVDA", "assetType": "EQUITY"}}],
                    "orderActivityCollection": (
                        [{"activityType": "EXECUTION", "executionLegs": [{"quantity": state["stop_filled_qty"], "price": 134.8}]}]
                        if state["stop_filled_qty"] > 0
                        else []
                    ),
                },
            )

        if path == "/trader/v1/accounts/ENC_HASH_ABC/orders/9001" and req.method == "PUT":
            payload = json.loads(body_txt)
            state["stop_qty"] = float(payload["orderLegCollection"][0]["quantity"])
            state["stop_price"] = float(payload["stopPrice"])
            return httpx.Response(201, headers={"Location": "https://api.schwabapi.com/trader/v1/accounts/ENC_HASH_ABC/orders/9002"})

        if path == "/trader/v1/accounts/ENC_HASH_ABC/orders" and req.method == "GET":
            return httpx.Response(
                200,
                json=[
                    # 0-fill REPLACED parent order must be ignored!
                    {"orderId": 9001, "status": "REPLACED", "quantity": 10.0, "filledQuantity": 0.0, "stopPrice": 135.0, "orderLegCollection": [{"instruction": "SELL", "quantity": 10.0, "instrument": {"symbol": "NVDA", "assetType": "EQUITY"}}]},
                    {"orderId": 9002, "status": "WORKING", "quantity": 5.0, "filledQuantity": 0.0, "stopPrice": 142.0, "orderLegCollection": [{"instruction": "SELL", "quantity": 5.0, "instrument": {"symbol": "NVDA", "assetType": "EQUITY"}}]},
                ],
            )

        return httpx.Response(404)

    tok_file = tmp_path / ".schwab_tokens.json"
    ad = SchwabGatewayAdapter(
        schwab_cfg=SchwabConnectionConfig(app_key="APPK", app_secret="APPS", callback_url="https://127.0.0.1:8182"),
        trd_env="REAL",
        token_file=tok_file,
        http_client=httpx.Client(transport=httpx.MockTransport(schwab_mock)),
    )

    t0 = 1_800_000_000.0
    ad.exchange_authorization_code("https://127.0.0.1:8182/?code=C0.b2b.test%40&session=xyz", now_ts=t0)
    assert ad.account_hash == "ENC_HASH_ABC"
    assert stat.S_IMODE(tok_file.stat().st_mode) == 0o600
    orig_refresh_exp = ad._tokens["refresh_expires_at"]
    assert ad.refresh_token_hours_remaining(now_ts=t0) == 168.0

    # Refreshing 30m access_token at T+2h MUST NOT extend the original 7-day refresh_expires_at!
    tok_after = ad._ensure_valid_access_token(now_ts=t0 + 7200)
    assert tok_after == "AT_REFRESHED"
    assert ad._tokens["refresh_expires_at"] == orig_refresh_exp
    assert ad.refresh_token_hours_remaining(now_ts=t0 + 5.5 * 86400) == 36.0  # <= 48h triggers renewal warning
    assert ad._ensure_valid_access_token(now_ts=t0 + 7.1 * 86400) is None  # Hard-expires after 7 days!

    # Reset valid clock for live trading checks
    ad._tokens["access_expires_at"] = time.time() + 1800 if False else (datetime.now(timezone.utc).timestamp() + 1800)
    ad._tokens["refresh_expires_at"] = datetime.now(timezone.utc).timestamp() + 5 * 86400

    # Unreserved `settled_cash_usd` = $3,000 cashBalance - $1,000 unsettledCash = $2,000 (not $1,500 double-deducted!)
    acct = ad.get_account_summary()
    assert acct["settled_cash_usd"] == 2000.0
    assert acct["cash_usd"] == 1500.0

    # Fractional lot (< 1.0 sh) never hits server-side STOP
    assert ad.place_or_update_protective_stop("NVDA", 0.5, 135.0) == "SIM-CLIENT-FRAC-STOP-NVDA"

    # Whole-share GTC STOP creation -> atomic PUT replacement capturing Location `9002`
    oid1 = ad.place_or_update_protective_stop("NVDA", 10.0, 135.0)
    assert oid1 == "9001"
    oid2 = ad.place_or_update_protective_stop("NVDA", 5.0, 142.0, existing_order_id="9001")
    assert oid2 == "9002" and ad.last_stop_sync_ok is True

    # `sync_open_orders` ignores 0-fill REPLACED `9001` and returns active `9002`
    synced = ad.sync_open_orders()
    assert [u.broker_order_id for u in synced] == ["9002"]

    # Short-flip guard 1: refuses GTC STOP when requested shares (8) > live held shares (4)
    state["held_nvda"] = 4.0
    assert ad.place_or_update_protective_stop("NVDA", 8.0, 142.0, existing_order_id="9001") is None
    assert ad.last_stop_sync_ok is False

    # Short-flip guard 2: if existing stop `9001` already FILLED overnight, dispatches fill callback and refuses duplicate!
    state["held_nvda"] = 10.0
    state["stop_status"] = "FILLED"
    state["stop_filled_qty"] = 10.0
    cb_updates: List[BrokerOrderUpdate] = []
    ad.register_order_callback(cb_updates.append)
    assert ad.place_or_update_protective_stop("NVDA", 10.0, 144.0, existing_order_id="9001") is None
    assert ad.last_stop_sync_ok is False
    assert len(cb_updates) == 1 and cb_updates[0].status == OrderStatus.FILLED and cb_updates[0].avg_fill_price == 134.8


def test_alpaca_paper_patch_replacement_id_replaced_ignore_and_held_for_orders_sync() -> None:
    with pytest.raises(ValueError, match="SIMULATE-only"):
        AlpacaPaperExecutionAdapter(trd_env="REAL")

    orders_db: Dict[str, Dict[str, Any]] = {}

    def alpaca_paper_mock(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path == "/v2/account":
            return httpx.Response(200, json={"equity": "10000.00", "cash": "8500.00"})
        if path == "/v2/positions":
            return httpx.Response(200, json=[{"symbol": "MSFT", "qty": "6", "side": "long", "avg_entry_price": "400.0", "current_price": "415.0"}])
        if path == "/v2/orders" and req.method == "POST":
            body = json.loads(req.content.decode("utf-8"))
            oid = "AP-STOP-1" if body["type"] == "stop" else "AP-LIM-1"
            row = {
                "id": oid,
                "symbol": body["symbol"],
                "side": body["side"],
                "qty": body["qty"],
                "filled_qty": "0",
                "status": "accepted",
                "stop_price": body.get("stop_price"),
                "limit_price": body.get("limit_price"),
                "client_order_id": body.get("client_order_id", ""),
            }
            orders_db[oid] = row
            return httpx.Response(200, json=row)
        if path.startswith("/v2/orders/") and req.method == "GET":
            oid = path.split("/")[-1]
            return httpx.Response(200, json=orders_db[oid]) if oid in orders_db else httpx.Response(404)
        if path == "/v2/orders/AP-STOP-1" and req.method == "PATCH":
            body = json.loads(req.content.decode("utf-8"))
            orders_db["AP-STOP-1"]["status"] = "replaced"
            new_row = {
                "id": "AP-STOP-2",
                "symbol": "MSFT",
                "side": "sell",
                "qty": body["qty"],
                "filled_qty": "0",
                "status": "accepted",
                "stop_price": body["stop_price"],
                "client_order_id": "",
            }
            orders_db["AP-STOP-2"] = new_row
            return httpx.Response(200, json=new_row)
        if path == "/v2/orders/AP-STOP-2" and req.method == "DELETE":
            orders_db["AP-STOP-2"]["status"] = "canceled"
            return httpx.Response(204)
        if path == "/v2/orders" and req.method == "GET":
            return httpx.Response(200, json=list(orders_db.values()))
        return httpx.Response(404)

    ad = AlpacaPaperExecutionAdapter(
        alpaca_cfg=AlpacaDataConfig(api_key="PK_PAPER", secret_key="SK_PAPER"),
        trading_cfg=AlpacaTradingConfig(paper_base_url="https://paper-api.alpaca.markets"),
        http_client=httpx.Client(transport=httpx.MockTransport(alpaca_paper_mock)),
    )
    assert ad.connect() is True
    assert ad.place_or_update_protective_stop("MSFT", 0.4, 390.0) == "SIM-CLIENT-FRAC-STOP-MSFT"

    st1 = ad.place_or_update_protective_stop("MSFT", 6.0, 390.0)
    assert st1 == "AP-STOP-1"
    # Scale-out PATCH reduces qty 6 -> 3 and swaps ID `AP-STOP-1` -> `AP-STOP-2`!
    st2 = ad.place_or_update_protective_stop("MSFT", 3.0, 402.0, existing_order_id="AP-STOP-1")
    assert st2 == "AP-STOP-2"

    # `sync_open_orders` ignores 0-fill `"replaced"` parent `AP-STOP-1` so `AP-STOP-2` stays intact!
    synced = ad.sync_open_orders()
    assert [u.broker_order_id for u in synced] == ["AP-STOP-2"]
    assert ad.cancel_order("AP-STOP-2") is True


def test_manual_zinvest_action_sheet_causality_poison_bar_and_manual_fill_reconciliation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root_settings = AppSettings.load()
    cfg_dir = tmp_path / "config"
    shutil.copytree(root_settings.root_dir / "config", cfg_dir)
    (cfg_dir / "settings.local.json").write_text(
        json.dumps({"trd_env": "SIMULATE", "broker_provider": "manual_zinvest", "account_tier": "tier_3k"}),
        encoding="utf-8",
    )
    settings = AppSettings.load(tmp_path)
    gw = create_broker_gateway(settings)
    assert isinstance(gw, ManualZinvestAdapter)

    # Mandatory G1 Poison-Bar Test on `build_next_open_action_sheet()` during US RTH (`14:00 ET`):
    # Mutating today's (`2026-12-18`) 16:00 ET daily close to $0.01 MUST produce 100% identical tickets!
    session_rth_utc = datetime(2026, 12, 18, 14, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    clean_bars = _make_uptrend_universe_1d(session_rth_utc)
    poison_bars = {
        s: [
            Bar(b.symbol, b.timestamp, 0.01, 0.02, 0.01, 0.01, 100.0) if idx == len(blist) - 1 else b
            for idx, b in enumerate(blist)
        ]
        for s, blist in clean_bars.items()
    }

    d_clean = TradingDaemon(settings, store=StateStore(tmp_path / "clean.db"), market_data=_StaticDailyAdapter(clean_bars))
    d_poison = TradingDaemon(settings, store=StateStore(tmp_path / "poison.db"), market_data=_StaticDailyAdapter(poison_bars))
    # Seed an open profitable MSFT position opened prior to 2026-12-17 so RTH poison-bar check is non-vacuous!
    prior_ent = datetime(2026, 12, 10, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    for st_db in (d_clean.store, d_poison.store):
        st_db.upsert_position(
            OpenPosition("MSFT", "Technology", 2.0, 2.0, 460.0, prior_ent, 445.0, 445.0, 462.0, 15.0, stop_order_type="GTC_STOP", broker_stop_order_id="MANUAL-GTC-STOP-MSFT-2")
        )
    sheet_clean = build_next_open_action_sheet(d_clean, now_utc=session_rth_utc)
    sheet_poison = build_next_open_action_sheet(d_poison, now_utc=session_rth_utc)
    assert sheet_clean["completed_session_date_et"] == "2026-12-17"
    assert len(sheet_clean["stop_ratchet_tickets"]) >= 1  # Non-vacuous RTH position evaluation!
    assert "r_multiple" in sheet_clean["stop_ratchet_tickets"][0]
    assert sheet_clean["regime"] == sheet_poison["regime"]
    assert sheet_clean["stop_ratchet_tickets"] == sheet_poison["stop_ratchet_tickets"]
    assert sheet_clean["buy_tickets"] == sheet_poison["buy_tickets"]

    # Post-close (`16:10 ET` = Beijing morning): today's completed 1d bar (`2026-12-18`) IS admitted!
    d_fresh = TradingDaemon(settings, store=StateStore(tmp_path / "manual_ledger.db"), market_data=_StaticDailyAdapter(clean_bars))
    post_close_utc = datetime(2026, 12, 18, 16, 10, tzinfo=ET_TZ).astimezone(timezone.utc)
    sheet_post = build_next_open_action_sheet(d_fresh, now_utc=post_close_utc, notify=True)
    assert sheet_post["completed_session_date_et"] == "2026-12-18"
    assert len(sheet_post["buy_tickets"]) >= 1
    assert "r_multiple" in sheet_post["buy_tickets"][0] and "earnings_countdown_td" in sheet_post["buy_tickets"][0]

    # Manual Zinvest BUY -> partial SELL -> full SELL stateful ledger identity ($0.0000 drift!)
    b_res = record_manual_execution_fill(
        d_fresh, "NVDA", OrderSide.BUY, shares=6.0, fill_price=150.0, stop_price=141.0, now_utc=post_close_utc
    )
    assert b_res["status"] == "RECORDED_BUY" and b_res["fee_usd"] == 1.018
    s1_res = record_manual_execution_fill(
        d_fresh, "NVDA", OrderSide.SELL, shares=3.0, fill_price=165.0, stop_price=151.0, exit_reason="SCALE_OUT", now_utc=post_close_utc + timedelta(days=3)
    )
    assert s1_res["remaining_shares"] == 3.0
    s2_res = record_manual_execution_fill(
        d_fresh, "NVDA", OrderSide.SELL, shares=3.0, fill_price=172.0, exit_reason="CHANDELIER_TRAIL", now_utc=post_close_utc + timedelta(days=5)
    )
    assert s2_res["remaining_shares"] == 0.0
    ledger = d_fresh.store.reconcile_stateful_ledger("tier_3k", 3000.0)
    assert ledger["ok"] is True and abs(ledger["drift_usd"]) < 1e-3

    # Web API sanity check (`/api/dashboard` & `/api/manual-fill` with execution-only Schwab/Manual gateway)
    import sys

    web_ctx = ControlCenterApplication(settings)
    web_ctx.daemon.market_data = _StaticDailyAdapter(clean_bars)
    monkeypatch.setattr(sys.modules["zy_quant.web.app"], "ctx", web_ctx)
    client = TestClient(app)
    dash = client.get("/api/dashboard")
    assert dash.status_code == 200
    assert dash.json()["connection"]["broker_provider"] == "manual_zinvest"
    mf_resp = client.post("/api/manual-fill", json={"symbol": "MSFT", "side": "BUY", "shares": 2, "fill_price": 400.0, "stop_price": 376.0})
    assert mf_resp.status_code == 200 and mf_resp.json()["shares"] == 2.0


def test_cash_t1_gfv_vs_settled_t0_stop_freedom_and_margin_pdt_guard(tmp_path: Path) -> None:
    settings = AppSettings.load()
    tier_3k = settings.tiers_cfg.get_active("tier_3k")
    store_cash = StateStore(tmp_path / "cash_gfv.db")
    gate_cash = MandateRiskGate(store_cash, settings.strategy_cfg.daemon)

    day1_open = datetime(2026, 12, 17, 10, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    day2_eod = datetime(2026, 12, 18, 15, 40, tzinfo=ET_TZ).astimezone(timezone.utc)
    day3_eod = datetime(2026, 12, 21, 15, 40, tzinfo=ET_TZ).astimezone(timezone.utc)  # Monday T+1!

    # Start with $3,000 settled cash; buy $2,000 on Day 1 (settled), leaving $1,000 settled cash.
    store_cash.adjust_virtual_cash("tier_3k", -2000.0, 3000.0, trade_date_et_iso="2026-12-17")
    # Sell that position on Day 2 for $2,100 net proceeds -> total cash = $3,100, but settled cash = $1,000!
    store_cash.adjust_virtual_cash("tier_3k", +2100.0, 3000.0, trade_date_et_iso="2026-12-18")
    settled_d2 = store_cash.get_settled_virtual_cash("tier_3k", 3000.0, "2026-12-18")
    assert settled_d2 == 1000.0

    plan_1050 = PositionPlan(
        "NVDA", "Semiconductors", 7.0, 150.0, 150.10, 141.0, 9.0, 63.0, 1050.0, 0.05, 2.5, 2.0, SetupType.VCP_PIVOT_BREAKOUT
    )
    # Day 2 (`T+0` Friday of sale) AND Saturday/Sunday weekend: $2,100 sale proceeds remain UNSETTLED ($1,000 settled)!
    dec_d2 = gate_cash.check_entry(
        plan_1050, tier_3k, 3100.0, {}, now=day2_eod, raw_settled_cash_usd=settled_d2, account_mode="CASH", enforce_swing_heat=True
    )
    assert dec_d2.allowed is False and "gfv" in dec_d2.reason.lower()
    assert store_cash.get_settled_virtual_cash("tier_3k", 3000.0, "2026-12-19") == 1000.0  # Saturday still unsettled!
    assert store_cash.get_settled_virtual_cash("tier_3k", 3000.0, "2026-12-20") == 1000.0  # Sunday still unsettled!

    # Day 3 (`T+1` Monday): $2,100 sale proceeds are now 100% settled ($3,100) -> APPROVED!
    settled_d3 = store_cash.get_settled_virtual_cash("tier_3k", 3000.0, "2026-12-21")
    assert settled_d3 == 3100.0
    dec_d3 = gate_cash.check_entry(
        plan_1050, tier_3k, 3100.0, {}, now=day3_eod, raw_settled_cash_usd=settled_d3, account_mode="CASH", enforce_swing_heat=True
    )
    assert dec_d3.allowed is True

    # FINRA PDT Guard: record 3 distinct same-day T+0 round trips within 5 trading days
    store_pdt = StateStore(tmp_path / "margin_pdt.db")
    for idx, sym in enumerate(["AAPL", "AMD", "META"]):
        d_tr = add_trading_days(day2_eod.astimezone(ET_TZ).date(), -idx)
        en_t = datetime(d_tr.year, d_tr.month, d_tr.day, 10, 0, tzinfo=ET_TZ).astimezone(timezone.utc).isoformat()
        ex_t = datetime(d_tr.year, d_tr.month, d_tr.day, 15, 0, tzinfo=ET_TZ).astimezone(timezone.utc).isoformat()
        store_pdt.record_closed_trade(sym, "ORB_30M", 5.0, 100.0, 101.0, 0.05, 2.0, "EOD_T0_FLATTEN", en_t, exit_time=ex_t)

    gate_pdt = MandateRiskGate(store_pdt, settings.strategy_cfg.daemon)
    assert gate_pdt.count_rolling_5td_day_trades(day2_eod) == 3

    # `< $25k` MARGIN account blocks 4th entry, whereas CASH account and >= $25k MARGIN account are 100% EXEMPT!
    dec_margin_3k = gate_pdt.check_entry(plan_1050, tier_3k, 3100.0, {}, now=day2_eod, account_mode="MARGIN")
    assert dec_margin_3k.allowed is False and "pdt" in dec_margin_3k.reason.lower()
    dec_cash_exempt = gate_pdt.check_entry(plan_1050, tier_3k, 3100.0, {}, now=day2_eod, account_mode="CASH")
    assert dec_cash_exempt.allowed is True
    tier_25k = settings.tiers_cfg.get_active("tier_25k")
    dec_margin_25k = gate_pdt.check_entry(plan_1050, tier_25k, 26000.0, {}, now=day2_eod, account_mode="MARGIN")
    assert dec_margin_25k.allowed is True

    # BacktestEngine runs cleanly with SchwabZeroFeeModel & Cash GFV tracking
    bt_bars = _make_uptrend_universe_1d(day2_eod)
    bt_res = BacktestEngine(settings, _StaticDailyAdapter(bt_bars)).run(
        tier_key="tier_3k", symbols=["NVDA", "MSFT"], days=60, mode="swing_1d", clock_mode="1d"
    )
    assert bt_res.initial_equity_usd == 3000.0 and bt_res.final_equity_usd > 0


def test_review_round1_all_findings_regression_suite(tmp_path: Path) -> None:
    """
    Dedicated regression suite locking fixes for Review Agent Round 1 Findings (#1..#10):
      - #1: AlpacaPaper whole-share GTC STOP (`AP-STOP-*`) is NOT double-sold by `execute_fractional_client_stops`.
      - #2: Schwab & AlpacaPaper `get_open_positions()` emit `avg_price` -> `reconcile_broker_positions` adopts non-zero stop.
      - #3: Partial fill on `REPLACED` parent stop (`9001` -> `9002`) settles delta shares & syncs active child stop qty.
      - #4: Schwab `order_remarks` persists to `.schwab_tokens.json` & `find_order_for_broker_update` recovers `PENDING` crash.
      - #5: `refresh_watchlist` decoupled from `gateway.get_capital_flow` & `PortfolioAnalyticsService` reads `REAL` Schwab NAV.
      - #7: Empty QQQ RTH fallback uses `T-1` trading day & skips positions opened after `completed_as_of`.
      - #8: `cancel_order` returns `False` when order stays `WORKING` & Schwab `PUT` without `Location` fails closed.
      - #10: Realized Schwab BUY fill records `$0.00` hard fee (`slippage_bps=0.0`, zero synthetic slippage double-count).
    """
    from zy_quant.services.analytics import PortfolioAnalyticsService

    root_settings = AppSettings.load()
    cfg_dir = tmp_path / "config"
    shutil.copytree(root_settings.root_dir / "config", cfg_dir)
    (cfg_dir / "settings.local.json").write_text(
        json.dumps({"trd_env": "REAL", "broker_provider": "schwab", "account_tier": "tier_25k"}),
        encoding="utf-8",
    )
    real_settings = AppSettings.load(tmp_path)

    # #1: AlpacaPaper whole-share server GTC STOP must NOT trigger client-side duplicate LIMIT SELL!
    sell_calls: List[str] = []

    def ap_mock(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v2/account":
            return httpx.Response(200, json={"equity": "10000.0", "cash": "5000.0"})
        if req.url.path == "/v2/positions":
            return httpx.Response(200, json=[{"symbol": "NVDA", "qty": "10", "side": "long", "avg_entry_price": "150.0", "current_price": "138.0"}])
        if req.url.path == "/v2/orders" and req.method == "POST":
            sell_calls.append(req.content.decode("utf-8"))
            return httpx.Response(200, json={"id": "DUP-SELL"})
        return httpx.Response(200, json=[])

    ap_ad = AlpacaPaperExecutionAdapter(
        AlpacaDataConfig(api_key="PK", secret_key="SK"),
        AlpacaTradingConfig(),
        http_client=httpx.Client(transport=httpx.MockTransport(ap_mock)),
    )
    ap_ad.connect()
    # #2: Verify `avg_price` is populated and adopted with non-zero stop!
    st_adopt = StateStore(tmp_path / "adopt.db")
    rec_adopt = st_adopt.reconcile_broker_positions(ap_ad.get_open_positions())
    assert rec_adopt["adopted"] == ["NVDA"]
    adopted_nvda = st_adopt.get_positions()["NVDA"]
    assert adopted_nvda.entry_price == 150.0 and adopted_nvda.current_stop > 140.0

    # Arm real Alpaca Paper stop `AP-STOP-99` on whole-share NVDA -> breach price $138 < $146.25 stop:
    adopted_nvda.broker_stop_order_id = "AP-STOP-99"
    st_adopt.upsert_position(adopted_nvda)
    rth_now = datetime(2026, 12, 18, 10, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    md_breach = _StaticDailyAdapter(
        _make_uptrend_universe_1d(rth_now),
        bars_15m={"NVDA": [Bar("NVDA", rth_now, 140.0, 141.0, 137.0, 138.0, 100_000.0)]},
    )
    d_ap = TradingDaemon(root_settings, store=st_adopt, gateway=ap_ad, market_data=md_breach)
    assert d_ap.swing_pipeline.execute_fractional_client_stops(rth_now) == []
    assert sell_calls == []  # Zero duplicate LIMIT SELL!

    # #3 & #10: Replaced parent stop (`9001` -> `9002`) partial fill (`4.0` sh) settles & syncs `9002` down to `6.0` sh,
    #           and realized Schwab BUY fill records $0.00 hard fee!
    st_rep = StateStore(tmp_path / "rep_stop.db")
    d_sch = TradingDaemon(real_settings, store=st_rep, market_data=md_breach)
    sync_calls: List[tuple[str, float, float, str | None]] = []

    def _mock_place_stop(sym: str, sh: float, px: float, oid: str | None = None) -> str:
        sync_calls.append((sym, sh, px, oid))
        return "9003" if oid == "9002" else ("9001" if oid is None else "9002")

    d_sch._place_stop_order = _mock_place_stop  # type: ignore[method-assign]
    d_sch.gateway.last_stop_sync_ok = True  # type: ignore[attr-defined]

    # Crash-recovery PENDING order without `broker_order_id` or `remark` (#4) + $0.00 Schwab BUY hard fee (#10):
    st_rep.record_order_intent(
        "SWBUY-NVDA-20261218",
        "NVDA",
        OrderSide.BUY,
        10.0,
        150.10,
        "test",
        plan_meta={"sector": "Semiconductors", "initial_stop": 140.0, "risk_per_share": 10.0, "tier_key": "tier_25k"},
        created_at=datetime.now(timezone.utc),
    )
    d_sch.on_broker_order_update(
        BrokerOrderUpdate("8801", "NVDA", OrderSide.BUY, "LIMIT", OrderStatus.FILLED, "FILLED", 10.0, 150.0, 10.0, 150.0, remark="")
    )
    filled_buy_row = st_rep.get_order("SWBUY-NVDA-20261218")
    assert filled_buy_row is not None and filled_buy_row["status"] == "FILLED"
    assert float(filled_buy_row["fee_usd"]) == 0.0  # Exact $0.00 Schwab BUY hard fee!

    pos_nvda = st_rep.get_positions()["NVDA"]
    assert pos_nvda.broker_stop_order_id == "9001"
    # Ratchet stop $140 -> $145 (`9001` -> `9002` recorded in `replaced_stop_oids`)
    pos_nvda.current_stop = 145.0
    d_sch.commit_ratcheted_position(pos_nvda, prev_stop=140.0, prev_breakeven=False)
    assert st_rep.get_positions()["NVDA"].broker_stop_order_id == "9002"

    # 0-delta `REPLACED` event on `9001` (or `9002`) MUST NOT clear `9002`!
    d_sch.on_broker_order_update(
        BrokerOrderUpdate("9001", "NVDA", OrderSide.SELL, "STOP", OrderStatus.CANCELLED, "REPLACED", 10.0, 140.0, 0.0, 0.0)
    )
    assert st_rep.get_positions()["NVDA"].broker_stop_order_id == "9002"

    # Now `9001` reports a 4.0-share partial fill right before replacement!
    d_sch.on_broker_order_update(
        BrokerOrderUpdate("9001", "NVDA", OrderSide.SELL, "STOP", OrderStatus.CANCELLED, "REPLACED", 10.0, 140.0, 4.0, 140.0)
    )
    rem_nvda = st_rep.get_positions()["NVDA"]
    assert rem_nvda.shares == 6.0
    assert rem_nvda.broker_stop_order_id == "9003"  # Child stop synced down to 6.0 remaining shares!
    assert sync_calls[-1] == ("NVDA", 6.0, 145.0, "9002")

    # #4 & #8: Schwab `order_remarks` disk reload + `cancel_order` returns False when stuck `WORKING` + `PUT` without `Location` fails closed
    tok_p = tmp_path / ".schwab_tok_r1.json"

    def sch_edge_mock(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/oauth/token":
            return httpx.Response(200, json={"access_token": "AT1", "refresh_token": "RT1", "expires_in": 1800})
        if req.url.path == "/trader/v1/accounts/accountNumbers":
            return httpx.Response(200, json=[{"accountNumber": "111", "hashValue": "H1"}])
        if req.url.path == "/trader/v1/accounts/H1" and req.url.params.get("fields") == "positions":
            return httpx.Response(200, json={"securitiesAccount": {"positions": [{"instrument": {"symbol": "AAPL", "assetType": "EQUITY"}, "longQuantity": 5.0, "averageLongPrice": 200.0}]}})
        if req.url.path == "/trader/v1/accounts/H1/orders" and req.method == "POST":
            return httpx.Response(201, headers={"Location": "https://api.schwabapi.com/trader/v1/accounts/H1/orders/555"})
        if req.url.path == "/trader/v1/accounts/H1/orders/555":
            if req.method == "DELETE":
                return httpx.Response(200)
            if req.method == "PUT":
                return httpx.Response(201)  # Missing Location header!
            return httpx.Response(200, json={"orderId": 555, "status": "WORKING", "quantity": 5.0, "filledQuantity": 0.0, "stopPrice": 190.0})
        return httpx.Response(404)

    sch1 = SchwabGatewayAdapter(
        SchwabConnectionConfig(app_key="K", app_secret="S"),
        trd_env="REAL",
        token_file=tok_p,
        http_client=httpx.Client(transport=httpx.MockTransport(sch_edge_mock)),
    )
    sch1.exchange_authorization_code("CODE1")
    assert sch1.place_limit_order("AAPL", OrderSide.BUY, 5.0, 201.0, remark="CID-PERSIST-1") == "555"
    # Fresh adapter reloads `CID-PERSIST-1` from `.schwab_tokens.json`!
    sch2 = SchwabGatewayAdapter(
        SchwabConnectionConfig(app_key="K", app_secret="S"),
        trd_env="REAL",
        token_file=tok_p,
        http_client=httpx.Client(transport=httpx.MockTransport(sch_edge_mock)),
    )
    assert sch2._order_remarks.get("555") == "CID-PERSIST-1"
    # PUT without Location header returns None & last_stop_sync_ok=False (never returns dead `555`!)
    assert sch2.place_or_update_protective_stop("AAPL", 5.0, 195.0, existing_order_id="555") is None
    assert sch2.last_stop_sync_ok is False
    # `cancel_order` returns False when order remains `WORKING`!
    assert sch2.cancel_order("555") is False

    # #5: `PortfolioAnalyticsService` reads live Schwab REAL equity ($28,450.00 AND $0.00 unfunded, never $25k fallback!)
    pa_svc = PortfolioAnalyticsService(real_settings, st_rep)
    snap_zero = pa_svc.build_live_portfolio_snapshot(
        broker_summary={"equity_usd": 0.0, "cash_usd": 0.0, "sync_ok": 1.0}
    )
    assert snap_zero["portfolio"]["equity_usd"] == 0.0
    assert snap_zero["portfolio"]["cash_usd"] == 0.0
    assert snap_zero["portfolio"]["max_drawdown_pct"] == 0.0
    snap_real = pa_svc.build_live_portfolio_snapshot(
        broker_summary={"equity_usd": 28450.0, "cash_usd": 19450.0, "sync_ok": 1.0}
    )
    assert snap_real["portfolio"]["equity_usd"] == 28450.0

    # #7: Empty QQQ bars during intraday RTH (`14:00 ET`) falls back to `T-1` (`2026-12-17`), never leaking `2026-12-18`!
    no_qqq_bars = {"NVDA": _make_uptrend_universe_1d(rth_now)["NVDA"]}
    d_no_q = TradingDaemon(root_settings, store=StateStore(tmp_path / "no_q.db"), market_data=_StaticDailyAdapter(no_qqq_bars))
    sh_no_q = build_next_open_action_sheet(d_no_q, now_utc=rth_now)
    assert sh_no_q["completed_session_date_et"] == "2026-12-17"


def test_review_round2_manual_isolation_pending_new_patch_and_scale_out_state(tmp_path: Path) -> None:
    """
    Regression suite locking Review Agent Round 2 Findings (#1..#5):
      - #1: `ManualZinvestAdapter` (`is_manual_execution_only=True`) NEVER auto-settles phantom `PAPER-LOCAL`
            buys/sells during US RTH `step_scheduled()` or `run_phase()`, while `PaperLocalExecutionAdapter` DOES!
      - #2: `AlpacaPaperExecutionAdapter` `PATCH` returning `"pending_new"` (or `"filled"` triggering callback)
            preserves `new_oid` and never orphans the live replacement stop.
      - #3: `record_manual_execution_fill` auto-resolves GICS sector from `universe_100.yaml` (`XOM -> Energy`),
            persists `scaled_out` / `earnings_cushion_applied_date` on partial SELL (no duplicate pre-earnings ticket),
            and preserves `$0.0000` ledger identity on add-on BUY after partial scale-out!
      - #4: Empty QQQ bars on Saturday/Sunday (`18:00 ET`) resolves `completed_as_of` to Friday (`T-1`), not Saturday!
    """
    from zy_quant.models import EarningsEvent, PipelinePhase

    root_settings = AppSettings.load()
    cfg_dir = tmp_path / "config"
    shutil.copytree(root_settings.root_dir / "config", cfg_dir)
    (cfg_dir / "settings.local.json").write_text(
        json.dumps({"trd_env": "REAL", "broker_provider": "manual_zinvest", "account_tier": "tier_3k"}),
        encoding="utf-8",
    )
    man_real_settings = AppSettings.load(tmp_path)

    eod_rth_utc = datetime(2026, 12, 18, 15, 45, tzinfo=ET_TZ).astimezone(timezone.utc)
    bars_map = _make_uptrend_universe_1d(eod_rth_utc)
    d_man = TradingDaemon(
        man_real_settings,
        store=StateStore(tmp_path / "man_real.db"),
        market_data=_StaticDailyAdapter(bars_map),
    )

    # #3a: Manual BUY on XOM without explicit sector auto-resolves `"Energy"` from `universe_100.yaml`!
    fill_xom = record_manual_execution_fill(
        d_man, "XOM", OrderSide.BUY, shares=8.0, fill_price=110.0, stop_price=103.0, now_utc=eod_rth_utc - timedelta(days=3)
    )
    assert fill_xom["status"] == "RECORDED_BUY"
    assert d_man.store.get_positions()["XOM"].sector == "Energy"

    # #1: Running `step_scheduled()` AND `run_phase(EOD_DECISION_WINDOW)` during live US RTH in `manual_zinvest` mode
    #     executes `run_readonly_scan()` ONLY — zero phantom `PAPER-LOCAL` buys or sells touch `man_real.db`!
    sched_out = d_man.step_scheduled(now_override=eod_rth_utc)
    phase_out = d_man.swing_pipeline.run_phase(PipelinePhase.EOD_DECISION_WINDOW, now_utc=eod_rth_utc)
    assert sched_out.get("readonly_scan") is True and phase_out.get("readonly_scan") is True
    assert list(d_man.store.get_positions().keys()) == ["XOM"]
    assert d_man.store.get_positions()["XOM"].shares == 8.0

    # #3b & #3c: Partial `PRE_EARNINGS_CUSHION` manual SELL sets `scaled_out` + `earnings_cushion_applied_date`,
    #            and subsequent add-on manual BUY preserves `$0.0000` `reconcile_stateful_ledger` identity!
    d_man.earnings_feed.get_upcoming_events = lambda **kw: {"XOM": EarningsEvent("XOM", datetime(2026, 12, 21).date(), "BMO")}  # type: ignore[method-assign]
    record_manual_execution_fill(
        d_man,
        "XOM",
        OrderSide.SELL,
        shares=4.0,
        fill_price=122.0,
        stop_price=111.0,
        exit_reason="PRE_EARNINGS_CUSHION",
        now_utc=eod_rth_utc,
    )
    xom_after_scale = d_man.store.get_positions()["XOM"]
    assert xom_after_scale.scaled_out is True and xom_after_scale.earnings_cushion_applied_date == "2026-12-21"

    # Add-on BUY of 2.0 sh @ $124.0 after partial scale-out -> then full SELL of all 6.0 sh:
    record_manual_execution_fill(
        d_man, "XOM", OrderSide.BUY, shares=2.0, fill_price=124.0, stop_price=114.0, now_utc=eod_rth_utc + timedelta(days=4)
    )
    assert d_man.store.get_positions()["XOM"].broker_stop_order_id == "MANUAL-GTC-STOP-XOM-6"
    assert d_man.store.reconcile_stateful_ledger("tier_3k", 3000.0)["ok"] is True
    record_manual_execution_fill(
        d_man, "XOM", OrderSide.SELL, shares=6.0, fill_price=128.0, now_utc=eod_rth_utc + timedelta(days=6)
    )
    assert abs(d_man.store.reconcile_stateful_ledger("tier_3k", 3000.0)["drift_usd"]) < 1e-3

    # #2: AlpacaPaper PATCH staying in `"pending_new"` returns `new_oid` without orphaning!
    def ap_pending_mock(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v2/positions":
            return httpx.Response(200, json=[{"symbol": "NVDA", "qty": "5", "side": "long", "avg_entry_price": "150.0", "current_price": "165.0"}])
        if req.url.path == "/v2/orders/OLD-1" and req.method == "GET":
            return httpx.Response(200, json={"id": "OLD-1", "symbol": "NVDA", "side": "sell", "qty": "5", "filled_qty": "0", "status": "accepted", "stop_price": "142.0"})
        if req.url.path == "/v2/orders/OLD-1" and req.method == "PATCH":
            return httpx.Response(200, json={"id": "NEW-PENDING-2", "symbol": "NVDA", "side": "sell", "qty": "5", "filled_qty": "0", "status": "pending_new", "stop_price": "152.0"})
        if req.url.path == "/v2/orders/NEW-PENDING-2" and req.method == "GET":
            return httpx.Response(200, json={"id": "NEW-PENDING-2", "symbol": "NVDA", "side": "sell", "qty": "5", "filled_qty": "0", "status": "pending_new", "stop_price": "152.0"})
        return httpx.Response(404)

    ap_pend = AlpacaPaperExecutionAdapter(
        AlpacaDataConfig(api_key="PK", secret_key="SK"),
        AlpacaTradingConfig(),
        http_client=httpx.Client(transport=httpx.MockTransport(ap_pending_mock)),
    )
    assert ap_pend.place_or_update_protective_stop("NVDA", 5.0, 152.0, existing_order_id="OLD-1") == "NEW-PENDING-2"
    assert ap_pend.last_stop_sync_ok is True

    # #4: Empty QQQ bars on Saturday (`2026-12-19 18:00 ET`) resolves `completed_as_of` to Friday `2026-12-18`!
    sat_utc = datetime(2026, 12, 19, 18, 0, tzinfo=ET_TZ).astimezone(timezone.utc)
    d_sat = TradingDaemon(root_settings, store=StateStore(tmp_path / "sat.db"), market_data=_StaticDailyAdapter({"NVDA": bars_map["NVDA"]}))
    sh_sat = build_next_open_action_sheet(d_sat, now_utc=sat_utc)
    assert sh_sat["completed_session_date_et"] == "2026-12-18"


def test_review_round3_stop_crash_filter_patch_fill_race_readonly_sheet_and_settled_sizing(
    tmp_path: Path,
) -> None:
    """
    Regression suite locking Review Agent Round 3 Findings (#1..#4):
      - #1: Cancelled/historical `STOP` orders NEVER match `PENDING` `LIMIT` `EXIT-...` orders in `find_order_for_broker_update`!
      - #2: AlpacaPaper `PATCH` replacement stop filling immediately inside `_wait_order_ready` settles via `_place_stop_order`
            and returns `None` so `submit_broker_exit_order` aborts duplicate `LIMIT SELL`!
      - #3: Rapidly confirming >= 3 manual fills within 60s and calling `build_next_open_action_sheet()` NEVER latches `Auto-HALT`!
      - #4: `CASH` account mode sizes shares strictly within `settled_cash` (`$600` settled + `$600` unsettled -> sizes <= `$600` lot!).
    """
    settings = AppSettings.load()

    # #1: Cancelled STOP order (`order_type="STOP"`) MUST NOT match a PENDING `EXIT-...` LIMIT SELL order!
    st_r3 = StateStore(tmp_path / "r3_stop_filter.db")
    now_r3 = datetime.now(timezone.utc)
    st_r3.record_order_intent("EXIT-NVDA-FULL", "NVDA", OrderSide.SELL, 10.0, 148.0, "Full exit", created_at=now_r3)
    assert (
        st_r3.find_order_for_broker_update(
            "OLD-STOP-99", "", symbol="NVDA", side=OrderSide.SELL, qty=10.0, order_type="STOP", updated_time=now_r3.isoformat()
        )
        is None
    )
    # Also an older LIMIT order entered 30s BEFORE `orders.created_at` must not match!
    old_iso = (now_r3 - timedelta(seconds=30)).isoformat()
    assert (
        st_r3.find_order_for_broker_update(
            "STALE-LIM-1", "", symbol="NVDA", side=OrderSide.SELL, qty=10.0, order_type="LIMIT", updated_time=old_iso
        )
        is None
    )
    # Genuine post-submit LIMIT SELL order (`order_type="LIMIT"`, `updated_time >= created_at`) DOES match!
    matched = st_r3.find_order_for_broker_update(
        "LIVE-LIM-2", "", symbol="NVDA", side=OrderSide.SELL, qty=10.0, order_type="LIMIT", updated_time=(now_r3 + timedelta(seconds=1)).isoformat()
    )
    assert matched is not None and matched["client_order_id"] == "EXIT-NVDA-FULL"

    # #2: AlpacaPaper PATCH replacement stop (`AP-STOP-1` -> `AP-STOP-2`) filling immediately during scale-out
    #     settles the 5-share stop fill AND causes `submit_broker_exit_order` to abort without submitting a duplicate LIMIT SELL!
    limit_sells_sent: List[str] = []

    def ap_patch_fill_mock(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v2/positions":
            return httpx.Response(200, json=[{"symbol": "NVDA", "qty": "10", "side": "long", "avg_entry_price": "150.0", "current_price": "155.0"}])
        if req.url.path == "/v2/orders/AP-STOP-1" and req.method == "GET":
            return httpx.Response(200, json={"id": "AP-STOP-1", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": "10", "filled_qty": "0", "status": "accepted", "stop_price": "142.0"})
        if req.url.path == "/v2/orders/AP-STOP-1" and req.method == "PATCH":
            return httpx.Response(200, json={"id": "AP-STOP-2", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": "5", "filled_qty": "0", "status": "pending_new", "stop_price": "142.0"})
        if req.url.path == "/v2/orders/AP-STOP-2" and req.method == "GET":
            # Immediate fill on replacement stop!
            return httpx.Response(200, json={"id": "AP-STOP-2", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": "5", "filled_qty": "5", "filled_avg_price": "141.90", "status": "filled", "stop_price": "142.0"})
        if req.url.path == "/v2/orders" and req.method == "POST":
            body = json.loads(req.content.decode("utf-8"))
            if body.get("type") == "limit":
                limit_sells_sent.append(body["symbol"])
                return httpx.Response(200, json={"id": "DUP-LIM-SELL"})
            return httpx.Response(200, json={"id": "AP-STOP-3", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": body["qty"], "filled_qty": "0", "status": "accepted", "stop_price": body["stop_price"]})
        return httpx.Response(404)

    ap_race = AlpacaPaperExecutionAdapter(
        AlpacaDataConfig(api_key="PK", secret_key="SK"),
        AlpacaTradingConfig(),
        http_client=httpx.Client(transport=httpx.MockTransport(ap_patch_fill_mock)),
    )
    st_race = StateStore(tmp_path / "ap_race.db")
    bars_r3 = _make_uptrend_universe_1d(now_r3)
    d_race = TradingDaemon(settings, store=st_race, gateway=ap_race, market_data=_StaticDailyAdapter(bars_r3))
    pos_10 = OpenPosition("NVDA", "Semiconductors", 10.0, 10.0, 150.0, now_r3 - timedelta(days=5), 142.0, 142.0, 168.0, 8.0, broker_stop_order_id="AP-STOP-1")
    st_race.upsert_position(pos_10)
    st_race.record_order_intent("EXIT-SCALE-NVDA", "NVDA", OrderSide.SELL, 5.0, 167.0, "50% scale out", created_at=now_r3)

    ok_sub = d_race.submit_broker_exit_order(
        cid="EXIT-SCALE-NVDA",
        pos=pos_10,
        shares_to_sell=5.0,
        limit_price=167.0,
        note="50% scale out",
        is_partial_exit=True,
        prev_stop=142.0,
        prev_scaled_out=False,
        prev_breakeven=False,
    )
    assert ok_sub is False  # Aborted duplicate LIMIT SELL!
    assert limit_sells_sent == []
    assert st_race.get_positions()["NVDA"].shares == 5.0  # Immediate 5-share stop fill WAS settled!
    assert len(st_race.query_closed_trades(symbol="NVDA")) == 1

    # #3 & #4: 3 rapid manual fills in <60s + `build_next_open_action_sheet()` MUST NOT trigger Auto-HALT,
    #          and $600 settled cash + $600 unsettled sale sizes a valid <= $600 GFV-safe BUY ticket!
    st_burst = StateStore(tmp_path / "burst_sheet.db")
    post_fri = datetime(2026, 12, 18, 16, 15, tzinfo=ET_TZ).astimezone(timezone.utc)
    d_burst = TradingDaemon(settings, store=st_burst, market_data=_StaticDailyAdapter(_make_uptrend_universe_1d(post_fri)))
    for sym_b, px_b in [("AAPL", 220.0), ("AMD", 130.0), ("XOM", 110.0)]:
        record_manual_execution_fill(d_burst, sym_b, OrderSide.BUY, 1.0, px_b, stop_price=px_b * 0.94, now_utc=post_fri)
    assert d_burst.store.get_halt_state()["halted"] is False
    sh_burst = build_next_open_action_sheet(d_burst, now_utc=post_fri)
    assert d_burst.store.get_halt_state()["halted"] is False  # Pure read-only GET!
    assert sh_burst["regime"] in ("GREEN", "YELLOW", "RED")

    # Settled cash sizing check (`$600` settled + `$600` unsettled on `hybrid_1545` EOD / `pipeline`):
    st_sz = StateStore(tmp_path / "settled_sz.db")
    st_sz.adjust_virtual_cash("tier_3k", -2400.0, 3000.0, trade_date_et_iso="2026-12-17")  # $600 settled left
    st_sz.adjust_virtual_cash("tier_3k", +600.0, 3000.0, trade_date_et_iso="2026-12-18")   # +$600 unsettled today -> $1,200 total, $600 settled!
    assert st_sz.get_settled_virtual_cash("tier_3k", 3000.0, "2026-12-18") == 600.0
    # On Saturday `2026-12-19` (evaluating for Monday `2026-12-21` open, settle_date == `2026-12-21`), add a Monday unsettled sale:
    st_sz.adjust_virtual_cash("tier_3k", +500.0, 3000.0, trade_date_et_iso="2026-12-21")   # Settles Tuesday `2026-12-22`!
    d_sz = TradingDaemon(settings, store=st_sz, market_data=_StaticDailyAdapter(_make_uptrend_universe_1d(post_fri)))
    sh_sz = build_next_open_action_sheet(d_sz, now_utc=post_fri)
    # On Monday `2026-12-21`, settled cash = $1,200 (not $1,700); any BUY ticket notional is bounded cleanly!
    for bt in sh_sz["buy_tickets"]:
        assert bt["notional_usd"] <= 1200.0

    # Round 4 locks: Schwab HTTP error log redacts `account_hash` & T+0 partial scale-out + T+2 runner counts toward PDT!
    def sch_500_mock(req: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="upstream error", request=req)

    sch_err = SchwabGatewayAdapter(
        SchwabConnectionConfig(app_key="K", app_secret="S", account_hash="SECRET_HASH_999"),
        trd_env="REAL",
        http_client=httpx.Client(transport=httpx.MockTransport(sch_500_mock)),
    )
    sch_err._tokens = {"access_token": "AT", "access_expires_at": now_r3.timestamp() + 1800, "refresh_expires_at": now_r3.timestamp() + 86400}
    assert "SECRET_HASH_999" not in sch_err._sanitize_err("500 error for https://api.schwabapi.com/trader/v1/accounts/SECRET_HASH_999/orders")

    st_pdt_scale = StateStore(tmp_path / "pdt_scale.db")
    en_fri = datetime(2026, 12, 18, 10, 0, tzinfo=ET_TZ).astimezone(timezone.utc).isoformat()
    ex_fri_t0 = datetime(2026, 12, 18, 14, 0, tzinfo=ET_TZ).astimezone(timezone.utc).isoformat()
    ex_tue_t2 = datetime(2026, 12, 22, 15, 0, tzinfo=ET_TZ).astimezone(timezone.utc).isoformat()
    st_pdt_scale.record_closed_trade("NVDA", "ORB_30M", 3.0, 150.0, 155.0, 0.05, 5.0, "SCALE_OUT_2R", en_fri, exit_time=ex_fri_t0)
    st_pdt_scale.record_closed_trade("NVDA", "ORB_30M", 3.0, 150.0, 160.0, 0.05, 5.0, "CHANDELIER_TRAIL", en_fri, exit_time=ex_tue_t2)
    gate_scale = MandateRiskGate(st_pdt_scale, settings.strategy_cfg.daemon)
    assert gate_scale.count_rolling_5td_day_trades(datetime(2026, 12, 22, 15, 30, tzinfo=ET_TZ).astimezone(timezone.utc)) == 1


def test_review_round5_sync_stop_fill_no_resurrect_and_external_schwab_token_reload(
    tmp_path: Path,
) -> None:
    """
    Regression suite locking Review Agent Round 5 Findings (#1 & #2):
      - #1: When `commit_ratcheted_position` calls `_place_stop_order` and the stop synchronously fills all shares,
            the closed position is NEVER resurrected back into SQLite `positions`!
      - #2: When an external `zy-quant auth schwab` CLI process renews `data/.schwab_tokens.json` on disk while a
            long-lived `SchwabGatewayAdapter` is running in memory, the running adapter immediately detects the newer
            `st_mtime_ns` and NEVER overwrites the renewed 7-day `refresh_token`!
    """
    settings = AppSettings.load()
    now_r5 = datetime.now(timezone.utc)

    # #1: Synchronous full stop fill during `commit_ratcheted_position` MUST leave `"NVDA"` removed from SQLite!
    def ap_ratchet_fill_mock(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v2/positions":
            return httpx.Response(200, json=[{"symbol": "NVDA", "qty": "5", "side": "long", "avg_entry_price": "150.0", "current_price": "162.0"}])
        if req.url.path == "/v2/orders/AP-RATCH-1" and req.method == "GET":
            return httpx.Response(200, json={"id": "AP-RATCH-1", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": "5", "filled_qty": "0", "status": "accepted", "stop_price": "142.0"})
        if req.url.path == "/v2/orders/AP-RATCH-1" and req.method == "PATCH":
            return httpx.Response(200, json={"id": "AP-RATCH-2", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": "5", "filled_qty": "0", "status": "pending_new", "stop_price": "158.0"})
        if req.url.path == "/v2/orders/AP-RATCH-2" and req.method == "GET":
            return httpx.Response(200, json={"id": "AP-RATCH-2", "symbol": "NVDA", "side": "sell", "type": "stop", "qty": "5", "filled_qty": "5", "filled_avg_price": "157.90", "status": "filled", "stop_price": "158.0"})
        return httpx.Response(404)

    ap_r5 = AlpacaPaperExecutionAdapter(
        AlpacaDataConfig(api_key="PK", secret_key="SK"),
        AlpacaTradingConfig(),
        http_client=httpx.Client(transport=httpx.MockTransport(ap_ratchet_fill_mock)),
    )
    st_r5 = StateStore(tmp_path / "r5_ratchet.db")
    d_r5 = TradingDaemon(settings, store=st_r5, gateway=ap_r5, market_data=_StaticDailyAdapter(_make_uptrend_universe_1d(now_r5)))
    pos_r5 = OpenPosition("NVDA", "Semiconductors", 5.0, 5.0, 150.0, now_r5 - timedelta(days=3), 142.0, 142.0, 165.0, 8.0, broker_stop_order_id="AP-RATCH-1")
    st_r5.upsert_position(pos_r5)

    pos_r5.current_stop = 158.0
    d_r5.commit_ratcheted_position(pos_r5, prev_stop=142.0, prev_breakeven=False)
    assert "NVDA" not in st_r5.get_positions()  # NOT resurrected!
    assert len(st_r5.query_closed_trades(symbol="NVDA")) == 1

    # #2: External CLI process renews `.schwab_tokens.json` while daemon `sch_daemon` is running in memory!
    tok_shared = tmp_path / ".schwab_shared_tokens.json"

    def sch_r5_mock(req: httpx.Request) -> httpx.Response:
        body = req.content.decode("utf-8") if req.content else ""
        if req.url.path == "/v1/oauth/token":
            if "CODE_NEW_WEEK" in body:
                return httpx.Response(200, json={"access_token": "AT_WEEK2", "refresh_token": "RT_WEEK2_FRESH", "expires_in": 1800})
            return httpx.Response(200, json={"access_token": "AT_WEEK1", "refresh_token": "RT_WEEK1_OLD", "expires_in": 1800})
        if req.url.path == "/trader/v1/accounts/accountNumbers":
            return httpx.Response(200, json=[{"accountNumber": "111", "hashValue": "H_SHARED"}])
        if req.url.path == "/trader/v1/accounts/H_SHARED/orders" and req.method == "POST":
            return httpx.Response(201, headers={"Location": "https://api.schwabapi.com/trader/v1/accounts/H_SHARED/orders/7771"})
        return httpx.Response(200, json={})

    t_week1 = now_r5.timestamp() - 6 * 86400  # 1 day left (`24h`)
    sch_daemon = SchwabGatewayAdapter(
        SchwabConnectionConfig(app_key="K", app_secret="S"),
        trd_env="REAL",
        token_file=tok_shared,
        http_client=httpx.Client(transport=httpx.MockTransport(sch_r5_mock)),
    )
    sch_daemon.exchange_authorization_code("CODE_WEEK1", now_ts=t_week1)
    assert sch_daemon.refresh_token_hours_remaining(now_ts=now_r5.timestamp()) == 24.0

    # Separate CLI process (`zy-quant auth schwab`) writes fresh 7-day (`168h`) tokens to `tok_shared`:
    import time as _time

    _time.sleep(0.01)
    sch_cli = SchwabGatewayAdapter(
        SchwabConnectionConfig(app_key="K", app_secret="S"),
        trd_env="REAL",
        token_file=tok_shared,
        http_client=httpx.Client(transport=httpx.MockTransport(sch_r5_mock)),
    )
    sch_cli.exchange_authorization_code("CODE_NEW_WEEK", now_ts=now_r5.timestamp())

    # Long-lived `sch_daemon` immediately picks up the 168h renewal and preserves `RT_WEEK2_FRESH` when saving remarks!
    assert sch_daemon.refresh_token_hours_remaining(now_ts=now_r5.timestamp()) == 168.0
    assert sch_daemon.place_limit_order("NVDA", OrderSide.BUY, 2.0, 160.0, remark="CID-KEEP-WEEK2") == "7771"
    saved_disk = json.loads(tok_shared.read_text(encoding="utf-8"))
    assert saved_disk["refresh_token"] == "RT_WEEK2_FRESH"
    assert saved_disk["order_remarks"]["7771"] == "CID-KEEP-WEEK2"

    # Round 6 lock: Multi-print BUY partial fill where Print #2 stop modify fails transiently MUST preserve Print #1 live stop `"9001"`!
    st_mp = StateStore(tmp_path / "multiprint_buy.db")
    d_mp = TradingDaemon(settings, store=st_mp, market_data=_StaticDailyAdapter(_make_uptrend_universe_1d(now_r5)))
    st_mp.record_order_intent(
        "SWBUY-NVDA-MP",
        "NVDA",
        OrderSide.BUY,
        10.0,
        150.0,
        "multiprint",
        plan_meta={"sector": "Semiconductors", "initial_stop": 140.0, "risk_per_share": 10.0},
        created_at=now_r5,
    )
    stop_attempt = 0

    def _mp_stop(sym: str, sh: float, px: float, oid: str | None = None) -> str | None:
        nonlocal stop_attempt
        stop_attempt += 1
        if stop_attempt == 1:
            d_mp.gateway.last_stop_sync_ok = True  # type: ignore[attr-defined]
            return "9001"
        # Print #2 transient lag: stop modify fails (`None`, `last_stop_sync_ok=False`) while `9001` stays WORKING on broker!
        d_mp.gateway.last_stop_sync_ok = False  # type: ignore[attr-defined]
        return None

    d_mp._place_stop_order = _mp_stop  # type: ignore[method-assign]
    d_mp.on_broker_order_update(
        BrokerOrderUpdate("MP-BUY-1", "NVDA", OrderSide.BUY, "LIMIT", OrderStatus.PARTIAL_FILLED, "WORKING", 10.0, 150.0, 5.0, 150.0, remark="SWBUY-NVDA-MP")
    )
    assert st_mp.get_positions()["NVDA"].broker_stop_order_id == "9001"
    d_mp.on_broker_order_update(
        BrokerOrderUpdate("MP-BUY-1", "NVDA", OrderSide.BUY, "LIMIT", OrderStatus.FILLED, "FILLED", 10.0, 150.0, 10.0, 150.0, remark="SWBUY-NVDA-MP")
    )
    # `"9001"` MUST be preserved (never wiped to None!) so `heal_overnight_gtc_stops` modifies `"9001"` -> 10 sh cleanly!
    assert st_mp.get_positions()["NVDA"].shares == 10.0
    assert st_mp.get_positions()["NVDA"].broker_stop_order_id == "9001"






