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
    sheet_clean = build_next_open_action_sheet(d_clean, now_utc=session_rth_utc)
    sheet_poison = build_next_open_action_sheet(d_poison, now_utc=session_rth_utc)
    assert sheet_clean["completed_session_date_et"] == "2026-12-17"
    assert sheet_clean["regime"] == sheet_poison["regime"]
    assert sheet_clean["buy_tickets"] == sheet_poison["buy_tickets"]

    # Post-close (`16:10 ET` = Beijing morning): today's completed 1d bar (`2026-12-18`) IS admitted!
    post_close_utc = datetime(2026, 12, 18, 16, 10, tzinfo=ET_TZ).astimezone(timezone.utc)
    sheet_post = build_next_open_action_sheet(d_clean, now_utc=post_close_utc)
    assert sheet_post["completed_session_date_et"] == "2026-12-18"
    assert len(sheet_post["buy_tickets"]) >= 1

    # Manual Zinvest BUY -> partial SELL -> full SELL stateful ledger identity ($0.0000 drift!)
    b_res = record_manual_execution_fill(
        d_clean, "NVDA", OrderSide.BUY, shares=6.0, fill_price=150.0, stop_price=141.0, now_utc=post_close_utc
    )
    assert b_res["status"] == "RECORDED_BUY" and b_res["fee_usd"] == 1.018
    s1_res = record_manual_execution_fill(
        d_clean, "NVDA", OrderSide.SELL, shares=3.0, fill_price=165.0, stop_price=151.0, exit_reason="SCALE_OUT", now_utc=post_close_utc + timedelta(days=3)
    )
    assert s1_res["remaining_shares"] == 3.0
    s2_res = record_manual_execution_fill(
        d_clean, "NVDA", OrderSide.SELL, shares=3.0, fill_price=172.0, exit_reason="CHANDELIER_TRAIL", now_utc=post_close_utc + timedelta(days=5)
    )
    assert s2_res["remaining_shares"] == 0.0
    ledger = d_clean.store.reconcile_stateful_ledger("tier_3k", 3000.0)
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
    # Day 2 (`T+0` of sale): $1,050.70 > $1,000 settled cash -> BLOCKED by Cash GFV guard!
    dec_d2 = gate_cash.check_entry(
        plan_1050, tier_3k, 3100.0, {}, now=day2_eod, raw_settled_cash_usd=settled_d2, account_mode="CASH", enforce_swing_heat=True
    )
    assert dec_d2.allowed is False and "gfv" in dec_d2.reason.lower()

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
