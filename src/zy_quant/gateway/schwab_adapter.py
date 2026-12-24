from __future__ import annotations

import base64
import contextlib
import fcntl
import json
import logging
import math
import os
import re
import subprocess
import tempfile
import threading
import time
import webbrowser
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

from zy_quant.config import SchwabConnectionConfig, resolve_outbound_proxy_url
from zy_quant.gateway.base import BrokerExecutionAdapter
from zy_quant.models import BrokerOrderUpdate, OrderSide, OrderStatus

logger = logging.getLogger(__name__)


def map_schwab_order_status(raw_status: str, filled_qty: float = 0.0) -> OrderStatus:
    st = (raw_status or "").strip().upper()
    if st == "FILLED":
        return OrderStatus.FILLED
    if st in (
        "WORKING",
        "PENDING_ACTIVATION",
        "QUEUED",
        "ACCEPTED",
        "AWAITING_PARENT_ORDER",
        "AWAITING_CONDITION",
        "AWAITING_MANUAL_REVIEW",
        "AWAITING_UR_OUT",
        "PENDING_REPLACE",
        "PENDING_CANCEL",
        "NEW",
    ):
        return OrderStatus.PARTIAL_FILLED if filled_qty > 0 else OrderStatus.SUBMITTED
    if st in ("CANCELED", "CANCELLED", "REPLACED"):
        return OrderStatus.CANCELLED
    if st == "EXPIRED":
        return OrderStatus.EXPIRED
    if st == "REJECTED":
        return OrderStatus.FAILED
    return OrderStatus.PARTIAL_FILLED if filled_qty > 0 else OrderStatus.SUBMITTED


def extract_order_id_from_location(location_header: str) -> Optional[str]:
    if not location_header:
        return None
    clean = location_header.strip().rstrip("/")
    if not clean:
        return None
    tail = clean.split("/")[-1].split("?")[0].strip()
    return tail or None


def parse_schwab_order_dict(
    row: Dict[str, Any], remark_lookup: Optional[Dict[str, str]] = None
) -> Optional[BrokerOrderUpdate]:
    raw_status = str(row.get("status") or "").strip().upper()
    filled_qty = float(row.get("filledQuantity") or 0.0)
    # Ignore 0-fill REPLACED parent orders so atomic PUT replacements never emit spurious terminal events
    if raw_status == "REPLACED" and filled_qty <= 1e-6:
        return None

    oid = str(row.get("orderId") or "").strip()
    if not oid:
        return None

    legs = row.get("orderLegCollection") or []
    first_leg = legs[0] if legs else {}
    inst = first_leg.get("instrument") or {}
    sym = str(inst.get("symbol") or "").strip().upper()
    instruction = str(first_leg.get("instruction") or "BUY").upper()
    side = OrderSide.SELL if "SELL" in instruction else OrderSide.BUY
    qty = float(row.get("quantity") or first_leg.get("quantity") or 0.0)
    order_px = float(row.get("price") or row.get("stopPrice") or 0.0)

    # Compute volume-weighted fill price from orderActivityCollection execution legs when present
    exec_notional = 0.0
    exec_shares = 0.0
    for act in row.get("orderActivityCollection") or []:
        if str(act.get("activityType") or "").upper() != "EXECUTION":
            continue
        for ex in act.get("executionLegs") or []:
            q = float(ex.get("quantity") or 0.0)
            p = float(ex.get("price") or 0.0)
            if q > 0 and p > 0:
                exec_shares += q
                exec_notional += q * p
    avg_px = round(exec_notional / exec_shares, 4) if exec_shares > 1e-6 else (order_px if filled_qty > 0 else 0.0)

    return BrokerOrderUpdate(
        broker_order_id=oid,
        symbol=sym,
        side=side,
        order_type=str(row.get("orderType") or "LIMIT").upper(),
        status=map_schwab_order_status(raw_status, filled_qty),
        raw_status=raw_status,
        qty=qty,
        price=order_px,
        filled_shares=filled_qty,
        avg_fill_price=avg_px,
        remark=(remark_lookup or {}).get(oid, ""),
        last_err_msg=str(row.get("statusDescription") or ""),
        updated_time=str(row.get("closeTime") or row.get("enteredTime") or ""),
    )


class SchwabGatewayAdapter(BrokerExecutionAdapter):
    """
    Pure-HTTPS Charles Schwab Trader API v1 Execution Adapter (`https://api.schwabapi.com/trader/v1`):
      - Zero local desktop gateway binary required.
      - OAuth2 token persistence (`chmod 600` gitignored `data/.schwab_tokens.json`) with automatic
        30-minute bearer refresh and non-resetting 7-day refresh-token expiry tracking (`<= 48h` warning).
      - Exact Cash-account unreserved `raw_settled_cash_usd` (`cashBalance - unsettledCash`) for GFV safety.
      - Persistent whole-share `STOP` (`GOOD_TILL_CANCEL`, `NORMAL` RTH) with atomic `PUT` replacement
        (`Location` header new `orderId` capture + live position short-flip guard).
    """

    REFRESH_TOKEN_LIFETIME_SEC = 7 * 24 * 3600  # 7 days per Schwab OAuth2 policy

    def __init__(
        self,
        schwab_cfg: Optional[SchwabConnectionConfig] = None,
        trd_env: str = "SIMULATE",
        token_file: Optional[Path] = None,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        cfg = schwab_cfg or SchwabConnectionConfig()
        self.app_key = (cfg.app_key or "").strip()
        self.app_secret = (cfg.app_secret or "").strip()
        self.callback_url = (cfg.callback_url or "https://127.0.0.1:8182").strip()
        self.account_hash = (cfg.account_hash or "").strip()
        self.account_mode = (cfg.account_mode or "MARGIN").strip().upper()
        self.base_url = (cfg.base_url or "https://api.schwabapi.com").rstrip("/")
        self.proxy_url = (cfg.proxy_url or "").strip()
        self.trd_env_name = (trd_env or "SIMULATE").strip().upper()
        self.token_path = token_file or Path(cfg.token_path or "data/.schwab_tokens.json")

        self._client = http_client
        self._owned_client: Optional[httpx.Client] = None
        self._token_lock = threading.RLock()
        self._file_lock_depth: int = 0
        self._file_lock_fd: Optional[int] = None
        self._tokens: Dict[str, Any] = {}
        self._tokens_mtime_ns: int = 0
        self._order_callback: Optional[Callable[[BrokerOrderUpdate], Any]] = None
        self._order_remarks: Dict[str, str] = {}

        self.last_order_sync_ok: bool = True
        self.last_position_sync_ok: bool = True
        self.last_stop_sync_ok: bool = True
        self._connected: bool = False
        self._load_tokens_from_disk()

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

    def _load_tokens_from_disk(self) -> None:
        with self._token_lock:
            if not self.token_path.exists():
                return
            try:
                st = self.token_path.stat()
                data = json.loads(self.token_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self._tokens = data
                    self._tokens_mtime_ns = st.st_mtime_ns
                    if not self.account_hash and data.get("account_hash"):
                        self.account_hash = str(data["account_hash"]).strip()
                    if data.get("account_mode") in ("MARGIN", "CASH"):
                        self.account_mode = str(data["account_mode"]).strip().upper()
                    saved_remarks = data.get("order_remarks")
                    if isinstance(saved_remarks, dict):
                        merged_rem = {str(k): str(v) for k, v in saved_remarks.items()}
                        merged_rem.update(self._order_remarks)
                        self._order_remarks = dict(list(merged_rem.items())[-500:])
            except Exception as exc:
                logger.warning("Failed to read Schwab token file %s: %s", self.token_path, exc)

    def _sync_tokens_if_disk_newer(self) -> None:
        """Hot-reloads `data/.schwab_tokens.json` when an external `zy-quant auth schwab` CLI process renews tokens."""
        with self._token_lock:
            if not self.token_path.exists():
                return
            try:
                disk_mtime = self.token_path.stat().st_mtime_ns
            except OSError:
                return
            if disk_mtime != self._tokens_mtime_ns:
                self._load_tokens_from_disk()

    @contextlib.contextmanager
    def _file_token_lock(self) -> Iterator[None]:
        """Re-entrant in-process RLock + cross-process fcntl.flock on `<token_path>.lock` (0o600)."""
        with self._token_lock:
            acquired_here = False
            if self._file_lock_depth == 0:
                self.token_path.parent.mkdir(parents=True, exist_ok=True)
                lock_path = Path(f"{self.token_path}.lock")
                fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    os.chmod(lock_path, 0o600)
                except OSError:
                    pass
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX)
                except Exception:
                    os.close(fd)
                    raise
                self._file_lock_fd = fd
                acquired_here = True
            self._file_lock_depth += 1
            try:
                yield
            finally:
                self._file_lock_depth -= 1
                if acquired_here and self._file_lock_fd is not None:
                    fd_to_close = self._file_lock_fd
                    self._file_lock_fd = None
                    try:
                        fcntl.flock(fd_to_close, fcntl.LOCK_UN)
                    finally:
                        os.close(fd_to_close)

    def _save_tokens_to_disk(self) -> None:
        with self._file_token_lock():
            self.token_path.parent.mkdir(parents=True, exist_ok=True)
            disk_remarks: Dict[str, str] = {}
            if self.token_path.exists():
                try:
                    disk_data = json.loads(self.token_path.read_text(encoding="utf-8"))
                    if isinstance(disk_data, dict):
                        raw_disk_rem = disk_data.get("order_remarks")
                        if isinstance(raw_disk_rem, dict):
                            disk_remarks = {str(k): str(v) for k, v in raw_disk_rem.items()}
                        if not self._tokens.get("account_hash") and disk_data.get("account_hash"):
                            self._tokens["account_hash"] = str(disk_data["account_hash"]).strip()
                            if not self.account_hash:
                                self.account_hash = self._tokens["account_hash"]
                        disk_bundle_ver = (
                            float(disk_data.get("refresh_expires_at") or 0.0),
                            float(disk_data.get("access_expires_at") or 0.0),
                        )
                        mem_bundle_ver = (
                            float(self._tokens.get("refresh_expires_at") or 0.0),
                            float(self._tokens.get("access_expires_at") or 0.0),
                        )
                        if disk_bundle_ver > mem_bundle_ver:
                            for k in (
                                "access_token",
                                "refresh_token",
                                "access_expires_at",
                                "refresh_issued_at",
                                "refresh_expires_at",
                                "account_hash",
                                "updated_at",
                            ):
                                if disk_data.get(k) is not None:
                                    self._tokens[k] = disk_data[k]
                except Exception:
                    pass

            merged_remarks = dict(disk_remarks)
            merged_remarks.update(self._order_remarks)
            self._order_remarks = dict(list(merged_remarks.items())[-500:])
            self._tokens["order_remarks"] = dict(self._order_remarks)

            tmp_path = (
                self.token_path.parent
                / f".{self.token_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
            )
            payload_bytes = (json.dumps(self._tokens, indent=2) + "\n").encode("utf-8")
            fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(payload_bytes)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.chmod(tmp_path, 0o600)
                os.replace(tmp_path, self.token_path)
                os.chmod(self.token_path, 0o600)
            except Exception:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            try:
                self._tokens_mtime_ns = self.token_path.stat().st_mtime_ns
            except OSError:
                pass

    def _basic_auth_header(self) -> str:
        raw = f"{self.app_key}:{self.app_secret}".encode("utf-8")
        return "Basic " + base64.b64encode(raw).decode("ascii")

    def _sanitize_err(self, exc: object) -> str:
        msg = str(exc)
        if self.account_hash:
            msg = msg.replace(self.account_hash, "***")
        return re.sub(r"(/trader/v1/accounts/)[^/?\s'\"]+", r"\1***", msg)

    def build_authorization_url(self) -> str:
        params = urlencode(
            {
                "response_type": "code",
                "client_id": self.app_key,
                "redirect_uri": self.callback_url,
            }
        )
        return f"{self.base_url}/v1/oauth/authorize?{params}"

    def refresh_token_hours_remaining(self, now_ts: Optional[float] = None) -> Optional[float]:
        with self._token_lock:
            self._sync_tokens_if_disk_newer()
            exp = float(self._tokens.get("refresh_expires_at") or 0.0)
            if exp <= 0:
                return None
            ref = time.time() if now_ts is None else now_ts
            return round((exp - ref) / 3600.0, 2)

    def exchange_authorization_code(self, code_or_redirect_url: str, now_ts: Optional[float] = None) -> Dict[str, Any]:
        """
        Exchanges an authorization `code` (or full `https://127.0.0.1:8182/?code=...` redirect URL)
        for initial `access_token` + 7-day `refresh_token`, URL-decoding `%40` -> `@` as required by Schwab.
        """
        raw = code_or_redirect_url.strip()
        code = raw
        if "code=" in raw:
            parsed = urlparse(raw)
            qs = parse_qs(parsed.query)
            if not qs.get("code"):
                raise ValueError("Redirect URL does not contain a '?code=' parameter.")
            code = qs["code"][0]

        client = self._get_http_client()
        resp = client.post(
            f"{self.base_url}/v1/oauth/token",
            headers={
                "Authorization": self._basic_auth_header(),
                "Content-Type": "application/x-www-form-urlencoded",
            },
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": self.callback_url,
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        ref_now = time.time() if now_ts is None else now_ts
        expires_in = int(payload.get("expires_in") or 1800)

        with self._file_token_lock():
            self._tokens = {
                "access_token": str(payload["access_token"]),
                "refresh_token": str(payload["refresh_token"]),
                "access_expires_at": ref_now + expires_in,
                "refresh_issued_at": ref_now,
                "refresh_expires_at": ref_now + self.REFRESH_TOKEN_LIFETIME_SEC,
                "account_hash": self.account_hash,
                "account_mode": self.account_mode,
                "order_remarks": dict(list(self._order_remarks.items())[-500:]),
                "updated_at": datetime.fromtimestamp(ref_now, tz=timezone.utc).isoformat(),
            }
            self._save_tokens_to_disk()

        self._ensure_account_hash()
        self._connected = True
        return dict(self._tokens)

    def _ensure_valid_access_token(self, now_ts: Optional[float] = None) -> Optional[str]:
        with self._file_token_lock():
            if self.token_path.exists():
                self._load_tokens_from_disk()
            access_tok = str(self._tokens.get("access_token") or "")
            refresh_tok = str(self._tokens.get("refresh_token") or "")
            access_exp = float(self._tokens.get("access_expires_at") or 0.0)
            refresh_exp = float(self._tokens.get("refresh_expires_at") or 0.0)
            ref_now = time.time() if now_ts is None else now_ts

            if access_tok and ref_now < (access_exp - 120.0):
                return access_tok
            if not refresh_tok or not self.app_key or not self.app_secret:
                return None
            if refresh_exp > 0 and ref_now >= refresh_exp:
                logger.error("Schwab 7-day refresh_token has expired; run `zy-quant auth schwab` to renew.")
                self._connected = False
                return None

            try:
                resp = self._get_http_client().post(
                    f"{self.base_url}/v1/oauth/token",
                    headers={
                        "Authorization": self._basic_auth_header(),
                        "Content-Type": "application/x-www-form-urlencoded",
                    },
                    data={
                        "grant_type": "refresh_token",
                        "refresh_token": refresh_tok,
                    },
                )
                resp.raise_for_status()
                payload = resp.json()
                new_access = str(payload["access_token"])
                # IMPORTANT: Refreshing access_token does NOT extend Schwab's original 7-day refresh_expires_at!
                if payload.get("refresh_token"):
                    self._tokens["refresh_token"] = str(payload["refresh_token"])
                self._tokens["access_token"] = new_access
                self._tokens["access_expires_at"] = ref_now + int(payload.get("expires_in") or 1800)
                self._tokens["updated_at"] = datetime.fromtimestamp(ref_now, tz=timezone.utc).isoformat()
                self._save_tokens_to_disk()
                return new_access
            except Exception as exc:
                logger.error("Schwab access_token refresh failed: %s", exc)
                self._connected = False
                return None

    def _auth_headers(self) -> Optional[Dict[str, str]]:
        tok = self._ensure_valid_access_token()
        if not tok:
            return None
        return {"Authorization": f"Bearer {tok}", "Accept": "application/json"}

    def _ensure_account_hash(self) -> Optional[str]:
        if self.account_hash:
            return self.account_hash
        headers = self._auth_headers()
        if not headers:
            return None
        try:
            resp = self._get_http_client().get(
                f"{self.base_url}/trader/v1/accounts/accountNumbers",
                headers=headers,
            )
            resp.raise_for_status()
            rows = resp.json() or []
            if isinstance(rows, list) and rows:
                h_val = str(rows[0].get("hashValue") or "").strip()
                if h_val:
                    self.account_hash = h_val
                    with self._token_lock:
                        self._tokens["account_hash"] = h_val
                        if self._tokens.get("access_token"):
                            self._save_tokens_to_disk()
                    return h_val
        except Exception as exc:
            logger.error("Failed to fetch Schwab accountNumbers hash: %s", exc)
        return None

    def connect(self) -> bool:
        if self.trd_env_name != "REAL":
            # In SIMULATE mode, SchwabGatewayAdapter stays passive (`PAPER-LOCAL`) so live Schwab orders never fire!
            self._connected = bool(self._ensure_valid_access_token() and self._ensure_account_hash())
            return self._connected
        tok = self._ensure_valid_access_token()
        if not tok:
            self._connected = False
            return False
        acc_h = self._ensure_account_hash()
        self._connected = bool(acc_h)
        return self._connected

    def is_connected(self) -> bool:
        if not self.app_key or not self.app_secret:
            return False
        self._sync_tokens_if_disk_newer()
        rem_h = self.refresh_token_hours_remaining()
        if rem_h is not None and rem_h <= 0:
            return False
        return bool(self._connected or (self._tokens.get("refresh_token") and (self.account_hash or self._tokens.get("account_hash"))))

    def has_target_account(self) -> bool:
        """
        Schwab has no server-side paper endpoint (`SIMULATE` runs safely via `PAPER-LOCAL` or `alpaca_paper`);
        live broker execution engages strictly when `trd_env_name == 'REAL'` and OAuth + `account_hash` are active!
        """
        if self.trd_env_name != "REAL":
            return False
        return bool(self._ensure_valid_access_token() and self._ensure_account_hash())

    def register_order_callback(self, callback: Callable[[BrokerOrderUpdate], Any]) -> None:
        self._order_callback = callback

    def get_account_summary(self) -> Dict[str, float]:
        headers = self._auth_headers()
        acc_h = self._ensure_account_hash()
        if not headers or not acc_h:
            return {"equity_usd": 0.0, "cash_usd": 0.0, "settled_cash_usd": 0.0, "fund_assets_usd": 0.0, "sync_ok": 0.0}
        try:
            resp = self._get_http_client().get(
                f"{self.base_url}/trader/v1/accounts/{acc_h}",
                headers=headers,
            )
            resp.raise_for_status()
            body = resp.json() or {}
            sec = body.get("securitiesAccount") or body
            acct_type = str(sec.get("type") or self.account_mode or "MARGIN").strip().upper()
            if acct_type in ("MARGIN", "CASH") and (
                acct_type != self.account_mode or self._tokens.get("account_mode") != acct_type
            ):
                self.account_mode = acct_type
                with self._token_lock:
                    self._tokens["account_mode"] = acct_type
                    self._save_tokens_to_disk()
            else:
                self.account_mode = acct_type
            cur = sec.get("currentBalances") or {}
            init = sec.get("initialBalances") or {}

            equity_usd = float(cur.get("liquidationValue") or init.get("liquidationValue") or 0.0)
            if "cashAvailableForTrading" in cur:
                avail_cash = float(cur.get("cashAvailableForTrading") or 0.0)
            elif "availableFunds" in cur:
                avail_cash = float(cur.get("availableFunds") or 0.0)
            else:
                avail_cash = float(cur.get("cashBalance") or 0.0)

            # Compute UNRESERVED settled cash (`cashBalance - unsettledCash`) BEFORE open BUY deductions
            # so `evaluate_pure_portfolio_risk()` never double-subtracts in-flight `active_buys`!
            unsettled = max(0.0, float(cur.get("unsettledCash") or 0.0))
            if "cashBalance" in cur:
                raw_settled = max(0.0, float(cur.get("cashBalance") or 0.0) - unsettled)
            elif "settledCash" in cur:
                raw_settled = max(0.0, float(cur.get("settledCash") or 0.0))
            else:
                raw_settled = max(0.0, avail_cash)

            return {
                "equity_usd": round(equity_usd, 2),
                "cash_usd": round(max(0.0, avail_cash), 2),
                "settled_cash_usd": round(raw_settled, 2),
                "unsettled_cash_usd": round(unsettled, 2),
                "fund_assets_usd": 0.0,
                "sync_ok": 1.0,
            }
        except Exception as exc:
            logger.error("Schwab get_account_summary failed: %s", self._sanitize_err(exc))
            return {"equity_usd": 0.0, "cash_usd": 0.0, "settled_cash_usd": 0.0, "fund_assets_usd": 0.0, "sync_ok": 0.0}

    def get_open_positions(self) -> Dict[str, Dict[str, float]]:
        headers = self._auth_headers()
        acc_h = self._ensure_account_hash()
        if not headers or not acc_h:
            self.last_position_sync_ok = False
            return {}
        try:
            resp = self._get_http_client().get(
                f"{self.base_url}/trader/v1/accounts/{acc_h}",
                params={"fields": "positions"},
                headers=headers,
            )
            resp.raise_for_status()
            sec = (resp.json() or {}).get("securitiesAccount") or {}
            out: Dict[str, Dict[str, float]] = {}
            for p in sec.get("positions") or []:
                inst = p.get("instrument") or {}
                if str(inst.get("assetType") or "").upper() not in ("EQUITY", "COLLECTIVE_INVESTMENT", "ETF"):
                    continue
                sym = str(inst.get("symbol") or "").strip().upper()
                qty = float(p.get("longQuantity") or 0.0)
                if sym and qty > 1e-6:
                    avg_px = float(p.get("averageLongPrice") or p.get("averagePrice") or 0.0)
                    mkt_val = float(p.get("marketValue") or (qty * avg_px))
                    mark_px = round(mkt_val / qty, 4) if qty > 0 and mkt_val > 0 else avg_px
                    out[sym] = {
                        "shares": qty,
                        "avg_price": avg_px,
                        "cost_price": avg_px,
                        "market_price": mark_px,
                    }
            self.last_position_sync_ok = True
            return out
        except Exception as exc:
            logger.error("Schwab get_open_positions failed: %s", self._sanitize_err(exc))
            self.last_position_sync_ok = False
            return {}

    def sync_open_orders(self, refresh_cache: bool = False) -> List[BrokerOrderUpdate]:
        _ = refresh_cache
        headers = self._auth_headers()
        acc_h = self._ensure_account_hash()
        if not headers or not acc_h:
            self.last_order_sync_ok = False
            return []
        now_utc = datetime.now(timezone.utc)
        from_iso = (now_utc - timedelta(days=60)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        to_iso = (now_utc + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        try:
            resp = self._get_http_client().get(
                f"{self.base_url}/trader/v1/accounts/{acc_h}/orders",
                params={"fromEnteredTime": from_iso, "toEnteredTime": to_iso, "maxResults": 200},
                headers=headers,
            )
            resp.raise_for_status()
            rows = resp.json() or []
            updates: List[BrokerOrderUpdate] = []
            for r in rows:
                upd = parse_schwab_order_dict(r, self._order_remarks)
                if upd is not None:
                    updates.append(upd)
            self.last_order_sync_ok = True
            return updates
        except Exception as exc:
            logger.error("Schwab sync_open_orders failed: %s", self._sanitize_err(exc))
            self.last_order_sync_ok = False
            return []

    def place_limit_order(
        self, symbol: str, side: OrderSide, shares: float, limit_price: float, remark: str = ""
    ) -> Optional[str]:
        if shares <= 0 or limit_price <= 0:
            return None
        if not self.has_target_account():
            return None
        headers = self._auth_headers()
        acc_h = self._ensure_account_hash()
        if not headers or not acc_h:
            return None
        payload = {
            "orderType": "LIMIT",
            "session": "NORMAL",
            "duration": "DAY",
            "price": f"{round(limit_price, 2):.2f}",
            "orderStrategyType": "SINGLE",
            "orderLegCollection": [
                {
                    "instruction": "BUY" if side == OrderSide.BUY else "SELL",
                    "quantity": round(shares, 4) if shares < 1.0 else int(round(shares)) if abs(shares - round(shares)) < 1e-6 else round(shares, 4),
                    "instrument": {"symbol": symbol.upper(), "assetType": "EQUITY"},
                }
            ],
        }
        try:
            resp = self._get_http_client().post(
                f"{self.base_url}/trader/v1/accounts/{acc_h}/orders",
                headers={**headers, "Content-Type": "application/json"},
                json=payload,
            )
            if resp.status_code not in (200, 201):
                logger.error("Schwab place_limit_order rejected (%s): %s", resp.status_code, self._sanitize_err(resp.text[:200]))
                return None
            oid = extract_order_id_from_location(resp.headers.get("Location", ""))
            if oid and remark:
                try:
                    with self._token_lock:
                        self._order_remarks[oid] = remark
                        self._tokens["order_remarks"] = dict(list(self._order_remarks.items())[-500:])
                        if self._tokens.get("access_token"):
                            self._save_tokens_to_disk()
                except Exception as save_exc:
                    logger.warning(
                        "Schwab order %s submitted for %s, but persisting order_remarks failed: %s",
                        oid,
                        symbol,
                        self._sanitize_err(save_exc),
                    )
            return oid
        except Exception as exc:
            logger.error("Schwab place_limit_order error for %s: %s", symbol, self._sanitize_err(exc))
            return None

    @staticmethod
    def _build_gtc_stop_payload(symbol: str, whole_qty: int, stop_price: float) -> Dict[str, Any]:
        return {
            "orderType": "STOP",
            "session": "NORMAL",
            "duration": "GOOD_TILL_CANCEL",
            "stopPrice": f"{round(stop_price, 2):.2f}",
            "orderStrategyType": "SINGLE",
            "orderLegCollection": [
                {
                    "instruction": "SELL",
                    "quantity": whole_qty,
                    "instrument": {"symbol": symbol.upper(), "assetType": "EQUITY"},
                }
            ],
        }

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

        # Fractional lots (< 1.0 sh) never use server-side GTC STOP; route via client-side RTH guard
        if shares < 1.0:
            self.last_stop_sync_ok = True
            return f"SIM-CLIENT-FRAC-STOP-{sym}"

        whole_qty = int(math.floor(shares + 1e-6))
        if not self.has_target_account():
            self.last_stop_sync_ok = True
            return existing_order_id or f"SIM-GTC-STOP-{sym}-{whole_qty}"

        headers = self._auth_headers()
        acc_h = self._ensure_account_hash()
        if not headers or not acc_h:
            self.last_stop_sync_ok = False
            return None

        # Short-Flip Guard 1: verify live broker position still holds >= `whole_qty` shares!
        live_positions = self.get_open_positions()
        if not self.last_position_sync_ok:
            self.last_stop_sync_ok = False
            return None
        held_qty = float((live_positions.get(sym) or {}).get("shares", 0.0))
        if held_qty < whole_qty - 1e-5:
            logger.warning(
                "Schwab short-flip guard blocked GTC STOP for %s: held=%s < requested=%s",
                sym,
                held_qty,
                whole_qty,
            )
            self.last_stop_sync_ok = False
            return None

        payload = self._build_gtc_stop_payload(sym, whole_qty, stop_price)
        client = self._get_http_client()

        # Short-Flip Guard 2 & Atomic PUT Replacement when `existing_order_id` exists
        if existing_order_id and not existing_order_id.startswith("SIM-"):
            try:
                get_resp = client.get(
                    f"{self.base_url}/trader/v1/accounts/{acc_h}/orders/{existing_order_id}",
                    headers=headers,
                )
            except Exception as exc:
                logger.error("Schwab existing stop inspect failed (%s): %s", existing_order_id, self._sanitize_err(exc))
                self.last_stop_sync_ok = False
                return None

            if get_resp.status_code == 200:
                row = get_resp.json() or {}
                raw_st = str(row.get("status") or "").upper()
                filled_q = float(row.get("filledQuantity") or 0.0)
                if raw_st == "FILLED" or filled_q > 1e-6:
                    upd = parse_schwab_order_dict(row, self._order_remarks)
                    if upd is not None and self._order_callback is not None:
                        self._order_callback(upd)
                    self.last_stop_sync_ok = False
                    return None

                if raw_st in ("WORKING", "PENDING_ACTIVATION", "QUEUED", "ACCEPTED", "AWAITING_CONDITION"):
                    cur_q = float(row.get("quantity") or 0.0)
                    cur_sp = float(row.get("stopPrice") or 0.0)
                    if abs(cur_q - whole_qty) < 1e-5 and abs(cur_sp - round(stop_price, 2)) < 0.005:
                        self.last_stop_sync_ok = True
                        return existing_order_id
                    try:
                        put_resp = client.put(
                            f"{self.base_url}/trader/v1/accounts/{acc_h}/orders/{existing_order_id}",
                            headers={**headers, "Content-Type": "application/json"},
                            json=payload,
                        )
                        if put_resp.status_code not in (200, 201):
                            logger.error(
                                "Schwab PUT replace stop failed (%s -> %s): %s",
                                existing_order_id,
                                put_resp.status_code,
                                self._sanitize_err(put_resp.text[:200]),
                            )
                            self.last_stop_sync_ok = False
                            return None
                        new_oid = extract_order_id_from_location(put_resp.headers.get("Location", ""))
                        if not new_oid:
                            logger.error("Schwab PUT replace stop returned 201 without Location header for %s", sym)
                            self.last_stop_sync_ok = False
                            return None
                        self.last_stop_sync_ok = True
                        return new_oid
                    except Exception as exc:
                        logger.error("Schwab PUT replace stop exception (%s): %s", existing_order_id, self._sanitize_err(exc))
                        self.last_stop_sync_ok = False
                        return None
                elif raw_st not in ("CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "REPLACED"):
                    # Ambiguous non-terminal state (e.g. PENDING_REPLACE / PENDING_CANCEL): fail closed
                    self.last_stop_sync_ok = False
                    return None
            elif get_resp.status_code != 404:
                self.last_stop_sync_ok = False
                return None

        # Place fresh GTC STOP order
        try:
            post_resp = client.post(
                f"{self.base_url}/trader/v1/accounts/{acc_h}/orders",
                headers={**headers, "Content-Type": "application/json"},
                json=payload,
            )
            if post_resp.status_code not in (200, 201):
                logger.error("Schwab POST GTC STOP failed (%s): %s", post_resp.status_code, self._sanitize_err(post_resp.text[:200]))
                self.last_stop_sync_ok = False
                return None
            oid = extract_order_id_from_location(post_resp.headers.get("Location", ""))
            self.last_stop_sync_ok = bool(oid)
            return oid
        except Exception as exc:
            logger.error("Schwab POST GTC STOP exception for %s: %s", sym, self._sanitize_err(exc))
            self.last_stop_sync_ok = False
            return None

    def cancel_order(self, order_id: str) -> bool:
        if not order_id or order_id.startswith("SIM-"):
            return True
        if self.trd_env_name != "REAL":
            return True
        if not self.has_target_account():
            return False
        headers = self._auth_headers()
        acc_h = self._ensure_account_hash()
        if not headers or not acc_h:
            return False
        try:
            resp = self._get_http_client().delete(
                f"{self.base_url}/trader/v1/accounts/{acc_h}/orders/{order_id}",
                headers=headers,
            )
            if resp.status_code not in (200, 202, 204):
                return False
            # Bounded confirmation poll (<= 2.0s) so held shares release before immediate follow-up SELL
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                chk = self._get_http_client().get(
                    f"{self.base_url}/trader/v1/accounts/{acc_h}/orders/{order_id}",
                    headers=headers,
                )
                if chk.status_code == 404:
                    return True
                if chk.status_code == 200:
                    st = str((chk.json() or {}).get("status") or "").upper()
                    if st in ("CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "REPLACED"):
                        return True
                    if st == "FILLED":
                        return False
                time.sleep(0.2)
            return False
        except Exception as exc:
            logger.error("Schwab cancel_order error (%s): %s", order_id, self._sanitize_err(exc))
            return False

    def get_broker_status(self) -> Dict[str, Any]:
        rem_h = self.refresh_token_hours_remaining()
        connected = self.is_connected()
        acct = self.get_account_summary() if (connected and self.trd_env_name == "REAL") else {}
        return {
            "broker_provider": "schwab",
            "connected": connected,
            "trd_env": self.trd_env_name,
            "account_mode": self.account_mode,
            "token_expires_in_hours": rem_h,
            "token_renewal_needed": bool(rem_h is not None and rem_h <= 48.0),
            "account_summary": acct,
        }

    def run_interactive_oauth(
        self, open_browser: bool = True, timeout_sec: int = 180
    ) -> Dict[str, Any]:
        """
        One-command local OAuth2 callback listener on `https://127.0.0.1:8182`:
        Generates an ephemeral self-signed TLS cert in `$TMPDIR`, opens the Schwab login URL,
        captures `?code=...` automatically, and exchanges + saves `chmod 600` tokens.
        """
        if not self.app_key or not self.app_secret:
            raise ValueError(
                "Schwab `app_key` and `app_secret` must be configured in `config/settings.local.json` first."
            )
        parsed_cb = urlparse(self.callback_url)
        host = parsed_cb.hostname or "127.0.0.1"
        port = parsed_cb.port or 8182
        auth_url = self.build_authorization_url()
        captured: Dict[str, str] = {}

        class _CallbackHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                qs = parse_qs(urlparse(self.path).query)
                if qs.get("code"):
                    captured["code"] = qs["code"][0]
                    body = b"<html><body><h2>zy-quant Schwab OAuth succeeded! You may close this tab.</h2></body></html>"
                    self.send_response(200)
                else:
                    body = b"<html><body><h2>Missing code parameter in callback.</h2></body></html>"
                    self.send_response(400)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        import ssl

        with tempfile.TemporaryDirectory() as tmp_dir:
            cert_file = Path(tmp_dir) / "cert.pem"
            key_file = Path(tmp_dir) / "key.pem"
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-keyout",
                    str(key_file),
                    "-out",
                    str(cert_file),
                    "-days",
                    "1",
                    "-nodes",
                    "-subj",
                    f"/CN={host}",
                ],
                check=True,
                capture_output=True,
            )
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))

            httpd = HTTPServer((host, port), _CallbackHandler)
            httpd.timeout = 1.0
            httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)

            print(f"\nAuthorize zy-quant in your browser:\n  {auth_url}\n")
            print(
                f"Listening on https://{host}:{port} for up to {timeout_sec}s "
                "(accept the local self-signed browser warning once redirected)..."
            )
            if open_browser:
                try:
                    webbrowser.open(auth_url)
                except Exception:
                    pass

            deadline = time.monotonic() + timeout_sec
            try:
                while time.monotonic() < deadline and "code" not in captured:
                    httpd.handle_request()
            finally:
                httpd.server_close()

        if "code" not in captured:
            raise TimeoutError(
                "Timed out waiting for Schwab OAuth redirect. You can also pass the redirected URL directly via: "
                "`zy-quant auth schwab --redirect-url 'https://127.0.0.1:8182/?code=...'`"
            )
        return self.exchange_authorization_code(captured["code"])
