from zy_quant.fees import SchwabZeroFeeModel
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


def test_scale_out_round_trip_splits_sell_legs_accurately() -> None:
    fm = SchwabZeroFeeModel(default_slippage_bps=0.0)
    single_exit = fm.estimate_round_trip(shares=10, entry_price=150.0, scale_out=False)
    split_exit = fm.estimate_round_trip(shares=10, entry_price=150.0, scale_out=True)
    # Splitting exit into two 5-share orders incurs a second $0.01 SEC + $0.01 TAF minimum floor on small lots
    assert split_exit["hard_fee_usd"] > single_exit["hard_fee_usd"]
