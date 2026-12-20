from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

from zy_quant.config import VALID_BROKER_PROVIDERS, AppSettings, normalize_broker_provider
from zy_quant.gateway.alpaca_paper_adapter import AlpacaPaperExecutionAdapter
from zy_quant.gateway.base import BrokerExecutionAdapter
from zy_quant.gateway.schwab_adapter import SchwabGatewayAdapter
from zy_quant.models import BrokerOrderUpdate, OrderSide


class PaperLocalExecutionAdapter(BrokerExecutionAdapter):
    """Zero-network local SQLite virtual simulation adapter (`PAPER-LOCAL`)."""

    def __init__(self, account_mode: str = "CASH") -> None:
        self.trd_env_name = "SIMULATE"
        self.account_mode = (account_mode or "CASH").strip().upper()
        self._order_callback: Optional[Callable[[BrokerOrderUpdate], Any]] = None
        self.last_order_sync_ok: bool = True
        self.last_position_sync_ok: bool = True
        self.last_stop_sync_ok: bool = True

    def connect(self) -> bool:
        return True

    def is_connected(self) -> bool:
        return True

    def close(self) -> None:
        return None

    def has_target_account(self) -> bool:
        return False

    def register_order_callback(self, callback: Callable[[BrokerOrderUpdate], Any]) -> None:
        self._order_callback = callback

    def get_account_summary(self) -> Dict[str, float]:
        return {"equity_usd": 0.0, "cash_usd": 0.0, "settled_cash_usd": 0.0, "fund_assets_usd": 0.0}

    def get_open_positions(self) -> Dict[str, Dict[str, float]]:
        return {}

    def place_limit_order(
        self, symbol: str, side: OrderSide, shares: float, limit_price: float, remark: str = ""
    ) -> Optional[str]:
        _ = remark
        if shares <= 0 or limit_price <= 0:
            return None
        return f"PAPER-{side.value}-{symbol.upper()}-{int(datetime.now(timezone.utc).timestamp())}"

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
            return None
        if shares < 1.0:
            return f"SIM-CLIENT-FRAC-STOP-{sym}"
        whole_qty = int(math.floor(shares + 1e-6))
        return existing_order_id or f"SIM-GTC-STOP-{sym}-{whole_qty}"

    def cancel_order(self, order_id: str) -> bool:
        _ = order_id
        return True

    def get_broker_status(self) -> Dict[str, Any]:
        return {
            "broker_provider": "paper_local",
            "connected": True,
            "trd_env": "SIMULATE",
            "account_mode": self.account_mode,
            "token_expires_in_hours": None,
            "account_summary": {},
        }


def create_broker_gateway(settings: AppSettings) -> BrokerExecutionAdapter:
    prov = normalize_broker_provider(settings.runtime_cfg.broker_provider)
    trd_env = settings.effective_trd_env
    acct_mode = settings.effective_account_mode

    if prov == "schwab":
        return SchwabGatewayAdapter(
            schwab_cfg=settings.runtime_cfg.schwab,
            trd_env=trd_env,
            token_file=settings.resolve_schwab_token_path(),
        )
    if prov == "alpaca_paper":
        return AlpacaPaperExecutionAdapter(
            alpaca_cfg=settings.runtime_cfg.alpaca,
            trading_cfg=settings.runtime_cfg.alpaca_trading,
            trd_env=trd_env,
        )
    if prov == "paper_local":
        return PaperLocalExecutionAdapter(account_mode=acct_mode)
    raise ValueError(
        f"Unsupported broker_provider '{prov}'. Expected one of: {', '.join(VALID_BROKER_PROVIDERS)}."
    )
