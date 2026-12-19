from zy_quant.fees import SchwabZeroFeeModel, ZinvestUSFeeModel
from zy_quant.models import OrderSide


def test_schwab_zero_commission_and_regulatory_floors_and_caps() -> None:
    fm = SchwabZeroFeeModel(default_slippage_bps=0.0)
    buy_fee = fm.estimate_leg(shares=10, price=150.0, side=OrderSide.BUY)
    sell_fee = fm.estimate_leg(shares=10, price=150.0, side=OrderSide.SELL)

    assert buy_fee.commission_usd == 0.0
    assert buy_fee.hard_fee_usd == 0.0
    assert sell_fee.commission_usd == 0.0
    assert sell_fee.regulatory_sec_fee_usd >= 0.01
    assert sell_fee.settlement_fee_usd == 0.01  # FINRA TAF $0.01 minimum

    # FINRA TAF $8.30 maximum cap on large share counts
    whale_sell = fm.estimate_leg(shares=100_000, price=10.0, side=OrderSide.SELL)
    assert round(whale_sell.settlement_fee_usd, 2) == 8.30


def test_zinvest_flat_platform_fee_and_per_share_settlement() -> None:
    fm = ZinvestUSFeeModel(default_slippage_bps=0.0)
    # $5,000 in a $5 stock = 1,000 shares -> $0.003/sh settlement adds $3.00/leg
    penny_rt = fm.estimate_round_trip(shares=1000, entry_price=5.0, slippage_bps=0.0)
    # $5,000 in a $250 leader = 20 shares -> ~$2.28 round trip
    leader_rt = fm.estimate_round_trip(shares=20, entry_price=250.0, slippage_bps=0.0)
    assert penny_rt["hard_fee_usd"] > 8.0
    assert 2.15 <= leader_rt["hard_fee_usd"] <= 2.40


def test_scale_out_round_trip_splits_sell_legs_accurately() -> None:
    fm = ZinvestUSFeeModel(default_slippage_bps=0.0)
    single_exit = fm.estimate_round_trip(shares=10, entry_price=150.0, scale_out=False)
    split_exit = fm.estimate_round_trip(shares=10, entry_price=150.0, scale_out=True)
    # Splitting exit into two 5-share orders incurs a second $1.00 Zinvest platform fee
    assert round(split_exit["hard_fee_usd"] - single_exit["hard_fee_usd"], 1) == 1.0
