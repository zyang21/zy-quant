from zy_quant.backtest.engine import BacktestEngine
from zy_quant.config import AppSettings
from zy_quant.gateway.yfinance_adapter import YahooMarketDataAdapter


def test_backtest_runs_cleanly_across_all_three_tiers() -> None:
    settings = AppSettings.load()
    adapter = YahooMarketDataAdapter(allow_synthetic_fallback=True)
    # Pre-seed synthetic cache for fast deterministic unit test
    for sym in ["QQQ", "SPY", "NVDA", "MSFT", "META", "AAPL"]:
        adapter._bar_cache[(sym, "15m", 20)] = adapter.generate_synthetic_bars(sym, "15m", 20)
        adapter._bar_cache[(sym, "1d", 60)] = adapter.generate_synthetic_bars(sym, "1d", 60)

    bt = BacktestEngine(settings, adapter)
    for tier_key in ("tier_1k", "tier_10k", "tier_100k"):
        res = bt.run(tier_key=tier_key, symbols=["NVDA", "MSFT", "META", "AAPL"], days=20)
        assert res.initial_equity_usd == settings.tiers_cfg.tiers[tier_key].reference_equity_usd
        assert res.final_equity_usd > 0
        assert res.green_bars + res.rest_bars > 0
