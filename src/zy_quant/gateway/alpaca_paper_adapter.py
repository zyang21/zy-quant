from __future__ import annotations

import logging
import math
import time
from typing import Any, Callable, Dict, List, Optional

import httpx

from zy_quant.config import AlpacaDataConfig, AlpacaTradingConfig, resolve_outbound_proxy_url
from zy_quant.gateway.base import BrokerExecutionAdapter
from zy_quant.models import BrokerOrderUpdate, OrderSide, OrderStatus

logger = logging.getLogger(__name__)


def map_alpaca_order_status(raw_status: str, filled_qty: float = 0.0) -> OrderStatus:
    st = (raw_status or "").strip().lower()
    if st == "filled":
        return OrderStatus.FILLED
    if st in (
        "new",
        "accepted",
        "pending_new",
        "partially_filled",
        "accepted_for_bidding",
        "held",
        "pending_cancel",
        "pending_replace",
        "calculated",
    ):
        return OrderStatus.PARTIAL_FILLED if filled_qty > 0 else OrderStatus.SUBMITTED
    if st in ("canceled", "cancelled", "replaced"):
        return OrderStatus.CANCELLED
    if st in ("expired", "done_for_day"):
        return OrderStatus.EXPIRED
    if st in ("rejected", "suspended", "stopped"):
        return OrderStatus.FAILED
    return OrderStatus.PARTIAL_FILLED if filled_qty > 0 else OrderStatus.SUBMITTED


def parse_alpaca_order_dict(row: Dict[str, Any]) -> Optional[BrokerOrderUpdate]:
    raw_st = str(row.get("status") or "").strip().lower()
    filled_qty = float(row.get("filled_qty") or 0.0)
    # Ignore 0-fill intermediate `"replaced"` parent orders so PATCH replacements never wipe new stop IDs
    if raw_st == "replaced" and filled_qty <= 1e-6:
        return None
    oid = str(row.get("id") or "").strip()
    if not oid:
        return None
    side = OrderSide.SELL if str(row.get("side") or "").lower() == "sell" else OrderSide.BUY
    qty = float(row.get("qty") or filled_qty or 0.0)
    avg_px = float(row.get("filled_avg_price") or 0.0)
    lim_px = float(row.get("limit_price") or row.get("stop_price") or avg_px or 0.0)
    return BrokerOrderUpdate(
        broker_order_id=oid,
        symbol=str(row.get("symbol") or "").strip().upper(),
        side=side,
        order_type=str(row.get("type") or "limit").upper(),
        status=map_alpaca_order_status(raw_st, filled_qty),
        raw_status=raw_st,
        qty=qty,
        price=lim_px,
        filled_shares=filled_qty,
        avg_fill_price=avg_px,
        remark=str(row.get("client_order_id") or ""),
        last_err_msg="",
        updated_time=str(row.get("updated_at") or row.get("submitted_at") or ""),
    )


class AlpacaPaperExecutionAdapter(BrokerExecutionAdapter):
    """
    Zero-Daemon Cloud Paper Execution Adapter over Alpaca Trading API v2 (`paper-api.alpaca.markets`):
      - Hard-locked to `SIMULATE` (`zy_quant_sim.db`) so paper orders can never touch `REAL` ledgers.
      - Supports RTH `limit` (`day`) entries/exits, whole-share `stop` (`gtc`, `extended_hours=False`),
        atomic `PATCH /v2/orders/{order_id}` capturing replacement `order_id`s, and bounded `held_for_orders`
        release checks before follow-up `LIMIT SELL` orders.
    """

    def __init__(
        self,
        alpaca_cfg: Optional[AlpacaDataConfig] = None,
        trading_cfg: Optional[AlpacaTradingConfig] = None,
        trd_env: str = "SIMULATE",
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        if (trd_env or "SIMULATE").strip().upper() == "REAL":
            raise ValueError("AlpacaPaperExecutionAdapter is strictly SIMULATE-only; refusing trd_env='REAL'.")
        d_cfg = alpaca_cfg or AlpacaDataConfig()
        t_cfg = trading_cfg or AlpacaTradingConfig()
        self.api_key = (d_cfg.api_key or "").strip()
        self.secret_key = (d_cfg.secret_key or "").strip()
        self.proxy_url = (d_cfg.proxy_url or "").strip()
        self.base_url = (t_cfg.paper_base_url or "https://paper-api.alpaca.markets").rstrip("/")
        if http_client is None and "paper" not in self.base_url.lower():
            raise ValueError(f"AlpacaPaperExecutionAdapter requires a paper endpoint, got: {self.base_url}")
        self.account_mode = (t_cfg.account_mode or "MARGIN").strip().upper()
        self.trd_env_name = "SIMULATE"
        self.supports_paper_gtc_stops = True

        self._client = http_client
        self._owned_client: Optional[httpx.Client] = None
        self._order_callback: Optional[Callable[[BrokerOrderUpdate], Any]] = None
        self._connected: bool = False
        self.last_order_sync_ok: bool = True
        self.last_position_sync_ok: bool = True
        self.last_stop_sync_ok: bool = True

    def _get_http_client(self) -> httpx.Client:
        if self._client is not None:
            return self._client
        if self._owned_client is None or self._owned_client.is_closed:
            proxy = resolve_outbound_proxy_url(self.proxy_url)
            self._owned_client = httpx.Client(
                timeout=15.0,
                limits=httpx.Limits(max_keepalive_connections=4, max_connections=8),
                proxy=proxy,
            )
        return self._owned_client

    def close(self) -> None:
        if self._owned_client is not None and not self._owned_client.is_closed:
            self._owned_client.close()
            self._owned_client = None
        self._connected = False

    def _headers(self) -> Dict[str, str]:
        return {
            "APCA-API-KEY-ID": self.api_key,
            "APCA-API-SECRET-KEY": self.secret_key,
            "Accept": "application/json",
        }

    def has_credentials(self) -> bool:
        return bool(self.api_key and self.secret_key)

    def connect(self) -> bool:
        if not self.has_credentials():
            self._connected = False
            return False
        try:
            resp = self._get_http_client().get(f"{self.base_url}/v2/account", headers=self._headers())
            self._connected = resp.status_code == 200
            return self._connected
        except Exception as exc:
            logger.warning("AlpacaPaperExecutionAdapter connect failed: %s", exc)
            self._connected = False
            return False

    def is_connected(self) -> bool:
        return bool(self._connected and self.has_credentials())

    def has_target_account(self) -> bool:
        return self.has_credentials() and (self._connected or self.connect())

    def register_order_callback(self, callback: Callable[[BrokerOrderUpdate], Any]) -> None:
        self._order_callback = callback

    def get_account_summary(self) -> Dict[str, float]:
        if not self.has_credentials():
            return {"equity_usd": 0.0, "cash_usd": 0.0, "settled_cash_usd": 0.0, "fund_assets_usd": 0.0}
        try:
            resp = self._get_http_client().get(f"{self.base_url}/v2/account", headers=self._headers())
            resp.raise_for_status()
            d = resp.json() or {}
            eq = float(d.get("equity") or 0.0)
            cash = float(d.get("cash") or 0.0)
            return {
                "equity_usd": round(eq, 2),
                "cash_usd": round(max(0.0, cash), 2),
                "settled_cash_usd": round(max(0.0, cash), 2),
                "fund_assets_usd": 0.0,
            }
        except Exception as exc:
            logger.error("AlpacaPaper get_account_summary failed: %s", exc)
            return {"equity_usd": 0.0, "cash_usd": 0.0, "settled_cash_usd": 0.0, "fund_assets_usd": 0.0}

    def get_open_positions(self) -> Dict[str, Dict[str, float]]:
        if not self.has_credentials():
            self.last_position_sync_ok = False
            return {}
        try:
            resp = self._get_http_client().get(f"{self.base_url}/v2/positions", headers=self._headers())
            resp.raise_for_status()
            out: Dict[str, Dict[str, float]] = {}
            for p in resp.json() or []:
                sym = str(p.get("symbol") or "").strip().upper()
                qty = float(p.get("qty") or 0.0)
                if sym and qty > 1e-6 and str(p.get("side") or "long").lower() == "long":
                    avg_px = float(p.get("avg_entry_price") or 0.0)
                    out[sym] = {
                        "shares": qty,
                        "avg_price": avg_px,
                        "cost_price": avg_px,
                        "market_price": float(p.get("current_price") or avg_px),
                    }
            self.last_position_sync_ok = True
            return out
        except Exception as exc:
            logger.error("AlpacaPaper get_open_positions failed: %s", exc)
            self.last_position_sync_ok = False
            return {}

    def sync_open_orders(self, refresh_cache: bool = False) -> List[BrokerOrderUpdate]:
        _ = refresh_cache
        if not self.has_credentials():
            self.last_order_sync_ok = False
            return []
        try:
            resp = self._get_http_client().get(
                f"{self.base_url}/v2/orders",
                params={"status": "all", "limit": 200, "direction": "desc"},
                headers=self._headers(),
            )
            resp.raise_for_status()
            out: List[BrokerOrderUpdate] = []
            for r in resp.json() or []:
                upd = parse_alpaca_order_dict(r)
                if upd is not None:
                    out.append(upd)
            self.last_order_sync_ok = True
            return out
        except Exception as exc:
            logger.error("AlpacaPaper sync_open_orders failed: %s", exc)
            self.last_order_sync_ok = False
            return []

    def place_limit_order(
        self, symbol: str, side: OrderSide, shares: float, limit_price: float, remark: str = ""
    ) -> Optional[str]:
        if shares <= 0 or limit_price <= 0 or not self.has_credentials():
            return None
        payload: Dict[str, Any] = {
            "symbol": symbol.upper(),
            "qty": str(int(round(shares))) if abs(shares - round(shares)) < 1e-6 else f"{round(shares, 6)}",
            "side": "buy" if side == OrderSide.BUY else "sell",
            "type": "limit",
            "time_in_force": "day",
            "limit_price": f"{round(limit_price, 2):.2f}",
            "extended_hours": False,
        }
        if remark:
            payload["client_order_id"] = remark[:48]
        try:
            resp = self._get_http_client().post(
                f"{self.base_url}/v2/orders",
                headers={**self._headers(), "Content-Type": "application/json"},
                json=payload,
            )
            if resp.status_code not in (200, 201):
                logger.error("AlpacaPaper place_limit_order rejected (%s): %s", resp.status_code, resp.text[:200])
                return None
            return str((resp.json() or {}).get("id") or "").strip() or None
        except Exception as exc:
            logger.error("AlpacaPaper place_limit_order error for %s: %s", symbol, exc)
            return None

    def _wait_order_ready(self, order_id: str, target_states: set[str], max_wait_s: float = 2.0) -> bool:
        deadline = time.monotonic() + max_wait_s
        last_status = ""
        while time.monotonic() < deadline:
            chk = self._get_http_client().get(f"{self.base_url}/v2/orders/{order_id}", headers=self._headers())
            if chk.status_code == 404 and "canceled" in target_states:
                return True
            if chk.status_code == 200:
                row = chk.json() or {}
                st = str(row.get("status") or "").lower()
                last_status = st
                if st in target_states:
                    return True
                if st == "filled":
                    upd = parse_alpaca_order_dict(row)
                    if upd is not None and self._order_callback is not None:
                        self._order_callback(upd)
                    # On cancel_order, filled means cancellation failed; on PATCH replacement, order executed cleanly!
                    return "canceled" not in target_states
                if st in ("rejected", "suspended", "stopped", "canceled", "cancelled", "expired") and st not in target_states:
                    return False
            time.sleep(0.15)
        # On cancel_order (`"canceled"` in target_states), fail closed on timeout;
        # on PATCH replacement where HTTP 200/201 already created `new_oid`, never orphan a non-rejected order!
        if "canceled" in target_states:
            return False
        return last_status in ("new", "accepted", "held", "pending_new", "accepted_for_bidding", "pending_replace", "partially_filled")

    def place_or_update_protective_stop(
        self,
        symbol: str,
        shares: float,
        stop_price: float,
        existing_order_id: Optional[str] = None,
        order_mode: str = "STOP",
    ) -> Optional[str]:
        _ = order_mode
        sym = symbol.upper()
        if shares <= 0 or stop_price <= 0:
            self.last_stop_sync_ok = False
            return None
        # Alpaca fractional shares do not support GTC STOP -> route via client-side RTH guard
        if shares < 1.0:
            self.last_stop_sync_ok = True
            return f"SIM-CLIENT-FRAC-STOP-{sym}"

        whole_qty = int(math.floor(shares + 1e-6))
        if not self.has_credentials():
            self.last_stop_sync_ok = True
            return existing_order_id or f"SIM-GTC-STOP-{sym}-{whole_qty}"

        live_pos = self.get_open_positions()
        if not self.last_position_sync_ok:
            self.last_stop_sync_ok = False
            return None
        held_qty = float((live_pos.get(sym) or {}).get("shares", 0.0))
        if held_qty < whole_qty - 1e-5:
            self.last_stop_sync_ok = False
            return None

        client = self._get_http_client()
        if existing_order_id and not existing_order_id.startswith("SIM-"):
            try:
                get_resp = client.get(
                    f"{self.base_url}/v2/orders/{existing_order_id}", headers=self._headers()
                )
            except Exception:
                self.last_stop_sync_ok = False
                return None

            if get_resp.status_code == 200:
                row = get_resp.json() or {}
                raw_st = str(row.get("status") or "").lower()
                filled_q = float(row.get("filled_qty") or 0.0)
                if raw_st == "filled" or filled_q > 1e-6:
                    upd = parse_alpaca_order_dict(row)
                    if upd is not None and self._order_callback is not None:
                        self._order_callback(upd)
                    self.last_stop_sync_ok = False
                    return None
                if raw_st in ("new", "accepted", "held", "pending_new"):
                    cur_q = float(row.get("qty") or 0.0)
                    cur_sp = float(row.get("stop_price") or 0.0)
                    if abs(cur_q - whole_qty) < 1e-5 and abs(cur_sp - round(stop_price, 2)) < 0.005:
                        self.last_stop_sync_ok = True
                        return existing_order_id
                    try:
                        patch_resp = client.patch(
                            f"{self.base_url}/v2/orders/{existing_order_id}",
                            headers={**self._headers(), "Content-Type": "application/json"},
                            json={
                                "qty": str(whole_qty),
                                "stop_price": f"{round(stop_price, 2):.2f}",
                                "time_in_force": "gtc",
                            },
                        )
                        if patch_resp.status_code not in (200, 201):
                            self.last_stop_sync_ok = False
                            return None
                        new_oid = str((patch_resp.json() or {}).get("id") or "").strip()
                        if not new_oid or not self._wait_order_ready(
                            new_oid,
                            {"new", "accepted", "held", "pending_new", "accepted_for_bidding"},
                            max_wait_s=2.0,
                        ):
                            self.last_stop_sync_ok = False
                            return None
                        self.last_stop_sync_ok = True
                        return new_oid
                    except Exception:
                        self.last_stop_sync_ok = False
                        return None
                elif raw_st not in ("canceled", "cancelled", "expired", "rejected", "replaced"):
                    self.last_stop_sync_ok = False
                    return None
            elif get_resp.status_code != 404:
                self.last_stop_sync_ok = False
                return None

        try:
            post_resp = client.post(
                f"{self.base_url}/v2/orders",
                headers={**self._headers(), "Content-Type": "application/json"},
                json={
                    "symbol": sym,
                    "qty": str(whole_qty),
                    "side": "sell",
                    "type": "stop",
                    "time_in_force": "gtc",
                    "stop_price": f"{round(stop_price, 2):.2f}",
                    "extended_hours": False,
                },
            )
            if post_resp.status_code not in (200, 201):
                self.last_stop_sync_ok = False
                return None
            oid = str((post_resp.json() or {}).get("id") or "").strip() or None
            self.last_stop_sync_ok = bool(oid)
            return oid
        except Exception:
            self.last_stop_sync_ok = False
            return None

    def cancel_order(self, order_id: str) -> bool:
        if not order_id or order_id.startswith("SIM-") or not self.has_credentials():
            return True
        try:
            resp = self._get_http_client().delete(
                f"{self.base_url}/v2/orders/{order_id}", headers=self._headers()
            )
            if resp.status_code not in (200, 202, 204):
                return False
            return self._wait_order_ready(order_id, {"canceled", "cancelled", "expired", "replaced"}, max_wait_s=2.0)
        except Exception:
            return False

    def get_broker_status(self) -> Dict[str, Any]:
        connected = self.is_connected()
        return {
            "broker_provider": "alpaca_paper",
            "connected": connected,
            "trd_env": "SIMULATE",
            "account_mode": self.account_mode,
            "token_expires_in_hours": None,
            "account_summary": self.get_account_summary() if connected else {},
        }
