from __future__ import annotations

from typing import Any, Dict

from zy_quant.config import VALID_BROKER_PROVIDERS, AppSettings, normalize_broker_provider
from zy_quant.gateway.alpaca_paper_adapter import AlpacaPaperExecutionAdapter
from zy_quant.gateway.base import BrokerExecutionAdapter
from zy_quant.gateway.futu_adapter import FutuGatewayAdapter
from zy_quant.gateway.manual_adapter import ManualZinvestAdapter
from zy_quant.gateway.schwab_adapter import SchwabGatewayAdapter


class PaperLocalExecutionAdapter(ManualZinvestAdapter):
    """Zero-network local SQLite virtual simulation adapter (`PAPER-LOCAL`)."""

    def __init__(self, account_mode: str = "CASH") -> None:
        super().__init__(trd_env="SIMULATE", account_mode=account_mode)
        self.is_manual_execution_only = False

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
    if prov == "manual_zinvest":
        return ManualZinvestAdapter(trd_env=trd_env, account_mode=acct_mode)
    if prov == "alpaca_paper":
        return AlpacaPaperExecutionAdapter(
            alpaca_cfg=settings.runtime_cfg.alpaca,
            trading_cfg=settings.runtime_cfg.alpaca_trading,
            trd_env=trd_env,
        )
    if prov == "paper_local":
        return PaperLocalExecutionAdapter(account_mode=acct_mode)
    if prov == "futu":
        futu_cfg = settings.runtime_cfg.futu.model_copy(update={"trd_env": trd_env})
        return FutuGatewayAdapter(
            futu_cfg=futu_cfg,
            allow_synthetic_fallback=settings.runtime_cfg.allow_synthetic_fallback,
        )
    raise ValueError(f"Unsupported broker_provider '{prov}'. Expected one of: {', '.join(VALID_BROKER_PROVIDERS)}.")
