from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, Optional, Protocol, runtime_checkable

from zy_quant.config import VALID_BROKER_PROVIDERS, normalize_broker_provider
from zy_quant.models import OrderSide


@dataclass(frozen=True)
class FeeBreakdown:
    commission_usd: float
    platform_fee_usd: float
    settlement_fee_usd: float
    regulatory_sec_fee_usd: float
    cat_fee_usd: float
    slippage_usd: float

    @property
    def hard_fee_usd(self) -> float:
        return round(
            self.commission_usd
            + self.platform_fee_usd
            + self.settlement_fee_usd
            + self.regulatory_sec_fee_usd
            + self.cat_fee_usd,
            4,
        )

    @property
    def total_friction_usd(self) -> float:
        return round(self.hard_fee_usd + self.slippage_usd, 4)


@runtime_checkable
class FeeModelProtocol(Protocol):
    default_slippage_bps: float

    def estimate_leg(
        self,
        shares: float,
        price: float,
        side: OrderSide,
        slippage_bps: Optional[float] = None,
    ) -> FeeBreakdown: ...

    def estimate_round_trip(
        self,
        shares: float,
        entry_price: float,
        exit_price: Optional[float] = None,
        slippage_bps: Optional[float] = None,
        scale_out: bool = False,
    ) -> Dict[str, float]: ...


def _estimate_round_trip_common(
    model: FeeModelProtocol,
    shares: float,
    entry_price: float,
    exit_price: Optional[float] = None,
    slippage_bps: Optional[float] = None,
    scale_out: bool = False,
) -> Dict[str, float]:
    sell_px = exit_price if exit_price is not None else entry_price
    buy_leg = model.estimate_leg(shares, entry_price, OrderSide.BUY, slippage_bps)

    if scale_out and shares >= 2.0:
        half_1 = math.floor(shares / 2.0)
        half_2 = shares - half_1
        sell_1 = model.estimate_leg(half_1, sell_px, OrderSide.SELL, slippage_bps)
        sell_2 = model.estimate_leg(half_2, sell_px, OrderSide.SELL, slippage_bps)
        hard_total = buy_leg.hard_fee_usd + sell_1.hard_fee_usd + sell_2.hard_fee_usd
        friction_total = (
            buy_leg.total_friction_usd
            + sell_1.total_friction_usd
            + sell_2.total_friction_usd
        )
    else:
        sell_leg = model.estimate_leg(shares, sell_px, OrderSide.SELL, slippage_bps)
        hard_total = buy_leg.hard_fee_usd + sell_leg.hard_fee_usd
        friction_total = buy_leg.total_friction_usd + sell_leg.total_friction_usd

    notional = shares * entry_price
    return {
        "notional_usd": round(notional, 2),
        "hard_fee_usd": round(hard_total, 4),
        "total_friction_usd": round(friction_total, 4),
        "breakeven_pct": round((friction_total / notional) * 100.0, 4) if notional > 0 else 0.0,
    }


def _us_regulatory_sell_fees(shares: float, notional: float, side: OrderSide) -> tuple[float, float]:
    """Exact US SELL-only regulatory pass-throughs: (SEC Section 31 fee, FINRA TAF fee)."""
    if side != OrderSide.SELL or shares <= 0 or notional <= 0:
        return 0.0, 0.0
    sec_fee = max(0.01, 0.0000206 * notional)
    taf_fee = min(8.30, max(0.01, 0.000166 * shares))
    return sec_fee, taf_fee


class SchwabZeroFeeModel:
    """
    2026 Charles Schwab International & Alpaca US Equities Zero-Commission Schedule:
      - Online Equity / ETF Commission: $0.00 (BUY & SELL)
      - Platform / Clearing Fee: $0.00
      - SELL-side US Regulatory Pass-Throughs:
          * SEC Section 31 Fee: 0.0000206 * notional, min $0.01
          * FINRA Trading Activity Fee (TAF): $0.000166/share, min $0.01, max $8.30/order
    """

    def __init__(self, default_slippage_bps: float = 1.5) -> None:
        self.default_slippage_bps = default_slippage_bps

    def estimate_leg(
        self,
        shares: float,
        price: float,
        side: OrderSide,
        slippage_bps: Optional[float] = None,
    ) -> FeeBreakdown:
        if shares <= 0 or price <= 0:
            return FeeBreakdown(0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
        notional = shares * price
        bps = self.default_slippage_bps if slippage_bps is None else slippage_bps
        slippage = notional * (bps / 10000.0)
        sec_fee, taf_fee = _us_regulatory_sell_fees(shares, notional, side)
        return FeeBreakdown(
            commission_usd=0.0,
            platform_fee_usd=0.0,
            settlement_fee_usd=taf_fee,
            regulatory_sec_fee_usd=sec_fee,
            cat_fee_usd=0.0,
            slippage_usd=slippage,
        )

    def estimate_round_trip(
        self,
        shares: float,
        entry_price: float,
        exit_price: Optional[float] = None,
        slippage_bps: Optional[float] = None,
        scale_out: bool = False,
    ) -> Dict[str, float]:
        return _estimate_round_trip_common(
            self, shares, entry_price, exit_price, slippage_bps, scale_out
        )


AlpacaZeroFeeModel = SchwabZeroFeeModel


class ZinvestUSFeeModel:
    """
    2026 Zinvest Global (`尊嘉金融`, HK SFC-regulated) US Equities Schedule:
      - Commission: $0.00/order
      - Platform Fee: $1.00/order flat
      - Third-Party Settlement Fee: $0.0030/share
      - SELL-side Regulatory Pass-Throughs: SEC (0.0000206 * notional, min $0.01) + FINRA TAF ($0.000166/sh, min $0.01, max $8.30)
    """

    def __init__(self, default_slippage_bps: float = 1.5) -> None:
        self.default_slippage_bps = default_slippage_bps

    def estimate_leg(
        self,
        shares: float,
        price: float,
        side: OrderSide,
        slippage_bps: Optional[float] = None,
    ) -> FeeBreakdown:
        if shares <= 0 or price <= 0:
            return FeeBreakdown(0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
        notional = shares * price
        bps = self.default_slippage_bps if slippage_bps is None else slippage_bps
        slippage = notional * (bps / 10000.0)
        sec_fee, taf_fee = _us_regulatory_sell_fees(shares, notional, side)
        settlement = 0.0030 * shares + taf_fee
        return FeeBreakdown(
            commission_usd=0.0,
            platform_fee_usd=1.00,
            settlement_fee_usd=settlement,
            regulatory_sec_fee_usd=sec_fee,
            cat_fee_usd=0.0,
            slippage_usd=slippage,
        )

    def estimate_round_trip(
        self,
        shares: float,
        entry_price: float,
        exit_price: Optional[float] = None,
        slippage_bps: Optional[float] = None,
        scale_out: bool = False,
    ) -> Dict[str, float]:
        return _estimate_round_trip_common(
            self, shares, entry_price, exit_price, slippage_bps, scale_out
        )


class FutuUSFeeModel:
    """
    Exact 2026 Futu HK US Equities & ETFs Fee Schedule:
    - Standard (>= 1 share, Fixed Package recommended below 274k shares/month):
        * Commission: $0.0049/share, min $0.99/order, max 0.5% of trade value (floor $0.99)
        * Platform Fee (Fixed): $0.0050/share, min $1.00/order, max 0.5% of trade value (floor $1.00)
        * Settlement Fee: $0.0030/share
        * Consolidated Audit Trail (CAT): $0.000003/share
        * SEC Regulatory Fee (SELL only): 0.0000206 * notional, min $0.01
    - Fractional (< 1 share, Futu HK rule 2.1):
        * Commission: $0.00
        * Platform Fee: 0.99% * notional, max $0.99/order (rounded up to nearest $0.01)
        * Third-party Settlement / SEC / CAT: $0.00
    """

    def __init__(self, default_slippage_bps: float = 1.5) -> None:
        self.default_slippage_bps = default_slippage_bps

    def estimate_leg(
        self,
        shares: float,
        price: float,
        side: OrderSide,
        slippage_bps: float | None = None,
    ) -> FeeBreakdown:
        if shares <= 0 or price <= 0:
            return FeeBreakdown(0.0, 0.0, 0.0, 0.0, 0.0, 0.0)

        notional = shares * price
        bps = self.default_slippage_bps if slippage_bps is None else slippage_bps
        slippage = notional * (bps / 10000.0)

        # Fractional share rule (< 1.0 share)
        if shares < 1.0:
            raw_plat = math.ceil((0.0099 * notional) * 100.0) / 100.0
            platform_fee = min(0.99, max(0.01, raw_plat))
            return FeeBreakdown(
                commission_usd=0.0,
                platform_fee_usd=platform_fee,
                settlement_fee_usd=0.0,
                regulatory_sec_fee_usd=0.0,
                cat_fee_usd=0.0,
                slippage_usd=slippage,
            )

        # Standard whole/mixed share order (>= 1.0 share)
        half_pct_cap = 0.005 * notional
        commission = max(0.99, min(0.0049 * shares, max(0.99, half_pct_cap)))
        platform_fee = max(1.00, min(0.0050 * shares, max(1.00, half_pct_cap)))
        settlement = 0.0030 * shares
        cat_fee = 0.000003 * shares
        sec_fee = max(0.01, 0.0000206 * notional) if side == OrderSide.SELL else 0.0

        return FeeBreakdown(
            commission_usd=commission,
            platform_fee_usd=platform_fee,
            settlement_fee_usd=settlement,
            regulatory_sec_fee_usd=sec_fee,
            cat_fee_usd=cat_fee,
            slippage_usd=slippage,
        )

    def estimate_round_trip(
        self,
        shares: float,
        entry_price: float,
        exit_price: float | None = None,
        slippage_bps: float | None = None,
        scale_out: bool = False,
    ) -> dict[str, float]:
        return _estimate_round_trip_common(
            self, shares, entry_price, exit_price, slippage_bps, scale_out
        )


def build_fee_model_for_provider(
    broker_provider: str, default_slippage_bps: float = 1.5
) -> FeeModelProtocol:
    provider = normalize_broker_provider(broker_provider)
    if provider in ("schwab", "alpaca_paper", "paper_local", "alpaca"):
        return SchwabZeroFeeModel(default_slippage_bps=default_slippage_bps)
    if provider == "manual_zinvest":
        return ZinvestUSFeeModel(default_slippage_bps=default_slippage_bps)
    if provider == "futu":
        return FutuUSFeeModel(default_slippage_bps=default_slippage_bps)
    raise ValueError(
        f"Unsupported broker_provider '{broker_provider}' for fee model. "
        f"Expected one of: {', '.join(VALID_BROKER_PROVIDERS)}."
    )
