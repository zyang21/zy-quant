from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field


def default_project_root() -> Path:
    root = Path(__file__).resolve().parents[2]
    load_dotenv(root / ".env", override=False)
    return root


def compute_config_signature(
    root_dir: Path, universe_file: Optional[str] = None
) -> tuple[Optional[tuple[int, int]], ...]:
    """
    Returns an immutable `(st_mtime_ns, st_size)` signature across all watched config files
    so `TradingDaemon` and `ControlCenterApplication` reload only when a file actually changes.
    """
    cfg_dir = root_dir / "config"
    uni_name = universe_file or "universe_100.yaml"
    uni_path = Path(uni_name) if Path(uni_name).is_absolute() else (cfg_dir / uni_name)
    watched = (
        cfg_dir / "settings.json",
        cfg_dir / "settings.local.json",
        cfg_dir / "tiers.yaml",
        cfg_dir / "watchlist_scoring.yaml",
        cfg_dir / "strategy.yaml",
        uni_path,
    )
    sig: list[Optional[tuple[int, int]]] = []
    for path in watched:
        try:
            st = path.stat()
            sig.append((st.st_mtime_ns, st.st_size))
        except OSError:
            sig.append(None)
    return tuple(sig)


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    merged = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge(merged[k], v)
        else:
            merged[k] = v
    return merged


VALID_BROKER_PROVIDERS = ("schwab", "alpaca_paper", "paper_local")


def normalize_broker_provider(raw: str) -> str:
    return (raw or "schwab").strip().lower()


def resolve_outbound_proxy_url(explicit_proxy: str = "") -> Optional[str]:
    """
    Resolves outbound HTTPS proxy for external broker/market-data APIs (`schwabapi.com`, `alpaca.markets`),
    so `launchd` background daemons (which do not inherit GUI browser proxy settings) route cleanly
    through local Clash when active, while automatically skipping dead/closed proxy ports.
    """
    cand = (
        explicit_proxy.strip()
        or os.getenv("ZY_PROXY_URL", "").strip()
        or os.getenv("HTTPS_PROXY", "").strip()
        or os.getenv("https_proxy", "").strip()
        or os.getenv("HTTP_PROXY", "").strip()
        or os.getenv("http_proxy", "").strip()
    )
    opt_port = os.getenv("OPTIMUS_PROXY_PORT", "").strip()
    if cand and not (opt_port and cand.endswith(f":{opt_port}")):
        return cand

    if sys.platform != "darwin" or os.getenv("ZY_DISABLE_SYSTEM_PROXY", "").strip() in ("1", "true", "TRUE"):
        return None

    try:
        proc = subprocess.run(
            ["scutil", "--proxy"],
            capture_output=True,
            text=True,
            timeout=1.0,
            check=False,
        )
        txt = proc.stdout or ""
        en_m = re.search(r"HTTPSEnable\s*:\s*(\d+)", txt)
        host_m = re.search(r"HTTPSProxy\s*:\s*(\S+)", txt)
        port_m = re.search(r"HTTPSPort\s*:\s*(\d+)", txt)
        if en_m and en_m.group(1) == "1" and host_m and port_m:
            host = host_m.group(1).strip()
            port = int(port_m.group(1))
            with socket.create_connection((host, port), timeout=0.15):
                return f"http://{host}:{port}"
    except Exception:
        return None
    return None


class SchwabConnectionConfig(BaseModel):
    app_key: str = ""
    app_secret: str = ""
    callback_url: str = "https://127.0.0.1:8182"
    account_hash: str = ""
    account_mode: str = "MARGIN"  # 'MARGIN' | 'CASH' (auto-synced from Schwab securitiesAccount.type)
    token_path: str = "data/.schwab_tokens.json"
    base_url: str = "https://api.schwabapi.com"
    proxy_url: str = ""


class AlpacaTradingConfig(BaseModel):
    paper_base_url: str = "https://paper-api.alpaca.markets"
    account_mode: str = "MARGIN"


class AlpacaDataConfig(BaseModel):
    enabled: bool = True
    api_key: str = ""
    secret_key: str = ""
    feed: str = "iex"
    base_url: str = "https://data.alpaca.markets"
    proxy_url: str = ""


class WebServerConfig(BaseModel):
    host: str = "127.0.0.1"
    port: int = 8088
    auto_start_daemon: bool = False


class RuntimeSettingsConfig(BaseModel):
    account_tier: Optional[str] = None
    trd_env: str = "SIMULATE"  # 'SIMULATE' | 'REAL'
    broker_provider: str = "schwab"  # 'schwab' | 'alpaca_paper' | 'paper_local'
    account_mode: str = "MARGIN"  # 'MARGIN' | 'CASH' (used for PDT / GFV governance)
    allow_synthetic_fallback: bool = False
    schwab: SchwabConnectionConfig = Field(default_factory=SchwabConnectionConfig)
    alpaca_trading: AlpacaTradingConfig = Field(default_factory=AlpacaTradingConfig)
    alpaca: AlpacaDataConfig = Field(default_factory=AlpacaDataConfig)
    web: WebServerConfig = Field(default_factory=WebServerConfig)


class TierProfile(BaseModel):
    label: str
    reference_equity_usd: float
    max_concurrent_positions: int
    max_position_pct: float
    min_order_notional_usd: float
    allow_fractional_shares: bool = False
    risk_per_trade_pct: float
    max_daily_loss_pct: float
    max_trades_per_day: int
    max_trades_per_week: int
    min_expected_move_pct: float
    edge_to_fee_multiple: float = 8.0
    allow_overnight_hold: bool = True
    enable_scale_out: bool = False
    scale_out_fraction: float = 0.50
    scale_out_target_r: float = 2.0
    min_scale_out_notional_usd: float = 1500.0
    enable_t0_eod_exit: bool = True
    eod_weak_exit_below_r: Optional[float] = None
    friday_min_cushion_r: Optional[float] = None
    enable_index_hedge: bool = False
    max_sector_weight_pct: float = 1.0
    max_single_equity_pct: float = 0.25
    max_sector_etf_pct: float = 0.35
    max_portfolio_heat_pct: float = 0.06
    max_drawdown_heat_pct: float = 0.12
    max_pair_corr: float = 0.75
    enforce_swing_caps: bool = False
    order_protection_bps: float = 5.0


class TiersConfig(BaseModel):
    active_tier: str = "tier_10k"
    tiers: Dict[str, TierProfile]

    def get_active(self, override: Optional[str] = None) -> TierProfile:
        key = override or os.getenv("ZY_ACCOUNT_TIER") or self.active_tier
        if key not in self.tiers:
            raise KeyError(f"Unknown account tier '{key}'. Available: {list(self.tiers)}")
        return self.tiers[key]


class HardFiltersConfig(BaseModel):
    min_price_usd: float = 50.0
    min_avg_daily_dollar_vol: float = 500_000_000.0
    min_institutional_pct: float = 0.55
    earnings_blackout_days: int = 2
    max_spread_bps: float = 8.0


class ScoringWeightsConfig(BaseModel):
    etf_core_weight: float = 0.30
    institutional_ownership: float = 0.20
    low_drawdown_stability: float = 0.15
    realtime_big_order_flow: float = 0.20
    insider_form4_catalyst: float = 0.15


class ScoringThresholdsConfig(BaseModel):
    min_watch_score: float = 62.0
    top_n_active: int = 8
    max_per_sector_in_top_n: int = 3
    red_day_rs_bonus_cap: float = 15.0


class UniverseSecurity(BaseModel):
    symbol: str
    sector: str
    cik: str = "0000000000"
    etf_core_score: float = Field(ge=0.0, le=1.0)
    baseline_inst_pct: float = Field(ge=0.0, le=1.0)


class WatchlistScoringConfig(BaseModel):
    hard_filters: HardFiltersConfig
    weights: ScoringWeightsConfig
    scoring_thresholds: ScoringThresholdsConfig
    universe_file: Optional[str] = None
    universe: List[UniverseSecurity] = Field(default_factory=list)


class RegimeConfig(BaseModel):
    primary_benchmark: str = "QQQ"
    secondary_benchmark: str = "SPY"
    volatility_symbol: str = "^VIX"
    daily_sma_period: int = 20
    vix_yellow_threshold: float = 28.0
    vix_red_threshold: float = 38.0
    sharp_intraday_drop_pct: float = -0.012
    yellow_position_scale: float = 0.65
    green_scan_interval_minutes: int = 15
    yellow_watchlist_interval_minutes: int = 45
    rest_watchlist_interval_minutes: int = 120


class VwapPullbackConfig(BaseModel):
    enabled: bool = True
    min_morning_rvol: float = 1.5
    max_pullback_rvol: float = 1.1
    vwap_touch_band_atr: float = 0.35


class OrbConfig(BaseModel):
    enabled: bool = True
    orb_minutes: int = 30
    min_breakout_rvol: float = 1.8
    require_positive_big_order_flow: bool = True


class EntryConfig(BaseModel):
    bar_timeframe: str = "15m"
    atr_period: int = 14
    ema_fast_period: int = 9
    ema_trend_period: int = 21
    entry_start_hour_et: int = 10
    entry_end_hour_et: int = 14
    entry_end_minute_et: int = 30
    require_stock_above_sma20: bool = True
    yellow_min_rs_outperformance: float = 0.015
    cooldown_hours_after_exit: int = 20
    vwap_pullback: VwapPullbackConfig
    opening_range_breakout: OrbConfig


class ExitModelsConfig(BaseModel):
    atr_stop_multiplier: float = 2.8
    initial_atr_1d_multiplier: float = 2.2
    min_stop_pct: float = 0.015
    max_hard_stop_pct: float = 0.040
    swing_max_hard_stop_pct: float = 0.090
    breakeven_trigger_r: float = 1.5
    chandelier_atr_multiplier: float = 2.8
    chandelier_atr_1d_multiplier: float = 4.0
    profit_lock_trigger_r: float = 1.8
    profit_lock_floor_ratio: float = 0.55
    time_stop_bars_15m: int = 52
    time_stop_trading_days: int = 14
    time_stop_min_progress_r: float = 0.15
    assumed_base_win_rate: float = 0.48
    expected_reward_atr_multiple: float = 6.5
    min_expectancy_r: float = 0.25


class StoplossGuardConfig(BaseModel):
    enabled: bool = True
    max_stops_in_window: int = 3
    lookback_trading_days: int = 10
    cooldown_trading_days: int = 5


class DaemonConfig(BaseModel):
    heartbeat_timeout_seconds: int = 30
    max_orders_per_minute: int = 3
    place_server_side_stop: bool = True
    server_stop_order_type: str = "STOP"  # 'STOP' (market-on-trigger GTC) | 'STOP_LIMIT'
    entry_order_ttl_seconds: int = 90
    exit_order_ttl_seconds: int = 60
    stoploss_guard: StoplossGuardConfig = Field(default_factory=StoplossGuardConfig)


class SwingPipelineConfig(BaseModel):
    daily_sma_fast: int = 50
    daily_sma_slow: int = 200
    breadth_green_pct: float = 50.0
    breadth_red_pct: float = 30.0
    pre_earnings_buffer_trading_days: int = 10
    pre_earnings_buffer_calendar_days: int = 14
    correlation_lookback_days: int = 60
    min_daily_history_bars: int = 260
    min_watch_score: float = 67.5  # Normalized equivalent of 62.0 (`(62.0 - 18.20) / 0.65 = 67.38`)


class CashSweepConfig(BaseModel):
    enabled: bool = True
    symbol: str = "SGOV"
    min_sweep_cash_usd: float = 500.0
    reserve_buffer_pct: float = 0.02
    require_settled_or_margin: bool = True
    fallback_annual_yield_pct: float = 0.036
    after_tax_yield_haircut: float = 0.90
    spread_per_share_usd: float = 0.01
    default_share_price_usd: float = 100.30


class StrategyConfig(BaseModel):
    mode: str = "swing_1d"  # 'swing_1d' | 'intraday_15m'
    regime: RegimeConfig
    entry: EntryConfig
    exit_models: ExitModelsConfig
    daemon: DaemonConfig
    swing: SwingPipelineConfig = Field(default_factory=SwingPipelineConfig)
    cash_sweep: CashSweepConfig = Field(default_factory=CashSweepConfig)


class AppSettings(BaseModel):
    root_dir: Path
    runtime_cfg: RuntimeSettingsConfig
    tiers_cfg: TiersConfig
    watchlist_cfg: WatchlistScoringConfig
    strategy_cfg: StrategyConfig

    @property
    def active_tier_key(self) -> str:
        return self.runtime_cfg.account_tier or os.getenv("ZY_ACCOUNT_TIER") or self.tiers_cfg.active_tier

    @property
    def active_tier_profile(self) -> TierProfile:
        return self.tiers_cfg.get_active(self.active_tier_key)

    @property
    def effective_trd_env(self) -> str:
        return (self.runtime_cfg.trd_env or "SIMULATE").strip().upper()

    @property
    def effective_account_mode(self) -> str:
        if "account_mode" in self.runtime_cfg.model_fields_set and self.runtime_cfg.account_mode:
            return self.runtime_cfg.account_mode.strip().upper()
        prov = (self.runtime_cfg.broker_provider or "schwab").strip().lower()
        if prov == "schwab" and self.runtime_cfg.schwab.account_mode:
            return self.runtime_cfg.schwab.account_mode.strip().upper()
        if prov == "alpaca_paper" and self.runtime_cfg.alpaca_trading.account_mode:
            return self.runtime_cfg.alpaca_trading.account_mode.strip().upper()
        return (self.runtime_cfg.account_mode or "MARGIN").strip().upper()

    def resolve_db_path(self, trd_env_override: Optional[str] = None) -> Path:
        """Separates simulation ledger (`zy_quant_sim.db`) from live trading ledger (`zy_quant_real.db`)."""
        env = (trd_env_override or self.effective_trd_env).strip().upper()
        filename = "zy_quant_real.db" if env == "REAL" else "zy_quant_sim.db"
        return self.root_dir / "data" / filename

    def resolve_schwab_token_path(self) -> Path:
        if bool(os.getenv("PYTEST_CURRENT_TEST")) and self.root_dir == default_project_root():
            return Path(tempfile.gettempdir()) / f"zy_quant_pytest_isolated_{os.getpid()}.json"
        raw_p = Path(self.runtime_cfg.schwab.token_path or "data/.schwab_tokens.json")
        return raw_p if raw_p.is_absolute() else (self.root_dir / raw_p)

    def resolve_bar_cache_path(self) -> Path:
        return self.root_dir / "data" / "cache" / "market_bars.db"

    @classmethod
    def load(cls, root_dir: Optional[Path] = None) -> "AppSettings":
        is_default_root_under_pytest = root_dir is None and bool(os.getenv("PYTEST_CURRENT_TEST") or "pytest" in sys.modules)
        root = root_dir or default_project_root()
        cfg_dir = root / "config"

        # Load unified JSON runtime settings + optional gitignored settings.local.json + env fallbacks
        runtime_raw: Dict[str, Any] = {}
        settings_json = cfg_dir / "settings.json"
        if settings_json.exists():
            runtime_raw = json.loads(settings_json.read_text(encoding="utf-8"))
            alpaca_tracked = runtime_raw.get("alpaca", {}) or {}
            schwab_tracked = runtime_raw.get("schwab", {}) or {}
            if (
                alpaca_tracked.get("api_key")
                or alpaca_tracked.get("secret_key")
                or schwab_tracked.get("app_key")
                or schwab_tracked.get("app_secret")
                or schwab_tracked.get("account_hash")
            ):
                raise ValueError(
                    "SECURITY BLOCK: Never store API credentials (`alpaca.api_key`, "
                    "`alpaca.secret_key`, `schwab.app_key`, `schwab.app_secret`, "
                    "`schwab.account_hash`) in tracked `config/settings.json`! "
                    "Place secrets in gitignored `config/settings.local.json`."
                )
        local_raw: Dict[str, Any] = {}
        local_json = cfg_dir / "settings.local.json"
        if local_json.exists() and not is_default_root_under_pytest:
            local_raw = json.loads(local_json.read_text(encoding="utf-8"))
            runtime_raw = _deep_merge(runtime_raw, local_raw)

        schwab_dict = dict(runtime_raw.get("schwab", {}) or {})
        if not schwab_dict.get("app_key") and os.getenv("ZY_SCHWAB_APP_KEY"):
            schwab_dict["app_key"] = os.environ["ZY_SCHWAB_APP_KEY"]
        if not schwab_dict.get("app_secret") and os.getenv("ZY_SCHWAB_APP_SECRET"):
            schwab_dict["app_secret"] = os.environ["ZY_SCHWAB_APP_SECRET"]
        if not schwab_dict.get("account_hash") and os.getenv("ZY_SCHWAB_ACCOUNT_HASH"):
            schwab_dict["account_hash"] = os.environ["ZY_SCHWAB_ACCOUNT_HASH"]
        if not schwab_dict.get("callback_url") and os.getenv("ZY_SCHWAB_CALLBACK_URL"):
            schwab_dict["callback_url"] = os.environ["ZY_SCHWAB_CALLBACK_URL"]
        runtime_raw["schwab"] = schwab_dict

        if os.getenv("ZY_BROKER_PROVIDER") and "broker_provider" not in local_raw:
            runtime_raw["broker_provider"] = os.environ["ZY_BROKER_PROVIDER"]

        if os.getenv("ZY_TRD_ENV"):
            runtime_raw["trd_env"] = os.environ["ZY_TRD_ENV"]
        elif "trd_env" in local_raw:
            runtime_raw["trd_env"] = local_raw["trd_env"]

        alpaca_dict = dict(runtime_raw.get("alpaca", {}) or {})
        env_apca_key = os.getenv("ZY_ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
        env_apca_sec = os.getenv("ZY_ALPACA_SECRET_KEY") or os.getenv("APCA_API_SECRET_KEY")
        if not alpaca_dict.get("api_key") and env_apca_key:
            alpaca_dict["api_key"] = env_apca_key
        if not alpaca_dict.get("secret_key") and env_apca_sec:
            alpaca_dict["secret_key"] = env_apca_sec
        if not alpaca_dict.get("feed") and os.getenv("ZY_ALPACA_FEED"):
            alpaca_dict["feed"] = os.environ["ZY_ALPACA_FEED"]
        runtime_raw["alpaca"] = alpaca_dict

        if not runtime_raw.get("account_tier") and os.getenv("ZY_ACCOUNT_TIER"):
            runtime_raw["account_tier"] = os.environ["ZY_ACCOUNT_TIER"]

        runtime_cfg = RuntimeSettingsConfig.model_validate(runtime_raw)
        prov_norm = normalize_broker_provider(runtime_cfg.broker_provider)
        runtime_cfg.broker_provider = prov_norm
        env_norm = (runtime_cfg.trd_env or "SIMULATE").strip().upper()
        if prov_norm not in VALID_BROKER_PROVIDERS:
            raise ValueError(
                f"Unknown broker_provider '{runtime_cfg.broker_provider}'. "
                f"Expected one of: {', '.join(VALID_BROKER_PROVIDERS)}."
            )
        if env_norm == "REAL" and prov_norm in ("alpaca_paper", "paper_local"):
            raise ValueError(
                f"ENVIRONMENT BLOCK: Paper-only broker_provider '{prov_norm}' cannot run with "
                "trd_env='REAL' (would write simulated trades into data/zy_quant_real.db)!"
            )

        with open(cfg_dir / "tiers.yaml", "r", encoding="utf-8") as f:
            tiers_raw = yaml.safe_load(f)
        if runtime_cfg.account_tier:
            tiers_raw["active_tier"] = runtime_cfg.account_tier
        with open(cfg_dir / "watchlist_scoring.yaml", "r", encoding="utf-8") as f:
            watch_raw = yaml.safe_load(f)

        # Optionally load external 100-stock sector-balanced universe YAML if configured
        uni_file = watch_raw.get("universe_file")
        if uni_file:
            uni_path = cfg_dir / str(uni_file)
            if uni_path.exists():
                with open(uni_path, "r", encoding="utf-8") as uf:
                    uni_doc = yaml.safe_load(uf) or {}
                if isinstance(uni_doc, dict) and uni_doc.get("universe"):
                    watch_raw["universe"] = uni_doc["universe"]

        with open(cfg_dir / "strategy.yaml", "r", encoding="utf-8") as f:
            strat_raw = yaml.safe_load(f)

        return cls(
            root_dir=root,
            runtime_cfg=runtime_cfg,
            tiers_cfg=TiersConfig.model_validate(tiers_raw),
            watchlist_cfg=WatchlistScoringConfig.model_validate(watch_raw),
            strategy_cfg=StrategyConfig.model_validate(strat_raw),
        )
