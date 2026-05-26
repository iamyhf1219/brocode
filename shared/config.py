"""
配置管理 — 从 YAML 加载，支持静态段（需重启）和动态段（热加载）。

优化点：
- 消除 load_config 中的字段重复（用 dataclass fields 自动匹配）
- 支持嵌套 dataclass 自动构建
"""

import yaml
from dataclasses import dataclass, field, fields, is_dataclass


@dataclass
class StrategyConfig:
    name: str
    enabled: bool = True
    params: dict = field(default_factory=dict)


@dataclass
class RiskConfig:
    max_position_size: float = 0.1
    max_total_exposure: float = 0.5
    max_daily_loss: float = 0.05
    circuit_breaker_pct: float = 0.02
    slippage_tolerance: float = 0.005


DEFAULT_FUSION_WEIGHTS = {
    "ema_cross": 0.25, "heat": 0.25, "event": 0.20,
    "structure": 0.15, "inflection": 0.15, "square_sentiment": 0.00,
}


@dataclass
class FusionConfig:
    weights: dict = field(default_factory=lambda: dict(DEFAULT_FUSION_WEIGHTS))
    entry_diff: float = 0.15
    min_weight: float = 0.2
    exit_threshold: float = 0.3


@dataclass
class SizingConfig:
    risk_per_trade: float = 0.15
    atr_period: int = 14
    atr_timeframe: str = "15m"
    stop_atr_multiplier: float = 1.5
    mode: str = "risk_pct"  # "risk_pct" or "three_part"
    leverage: float = 1.0


@dataclass
class ExitConfig:
    trailing_stop_pct: float = 0.05
    atr_stop_enabled: bool = False


@dataclass
class OptimizerConfig:
    enabled: bool = True
    review_interval: int = 10


@dataclass
class RegimeConfig:
    enabled: bool = True
    btc_leader_required: bool = True


@dataclass
class ProtectorConfig:
    enabled: bool = True
    max_consecutive_losses: int = 3
    risk_decay: float = 0.8
    risk_recovery: float = 1.05


@dataclass
class SymbolFilterConfig:
    enabled: bool = True
    min_notional_5m: float = 5000.0
    vol_spike_ratio: float = 1.2
    max_symbols: int = 50
    cache_seconds: int = 60


@dataclass
class Config:
    mode: str = "paper"  # paper / testnet / live
    initial_balance: float = 10000.0
    symbols: list[str] = field(default_factory=list)
    timeframes: list[str] = field(default_factory=lambda: ["1m", "5m", "15m"])
    api_key: str = ""
    api_secret: str = ""
    strategies: list[StrategyConfig] = field(default_factory=list)
    risk: RiskConfig = field(default_factory=RiskConfig)
    warmup_bars: int = 200
    cooldown_bars: int = 1
    dashboard_port: int = 8080
    # Square 监控
    proxy: str = ""
    square_enabled: bool = True
    square_interval: int = 60
    # 止损默认百分比
    default_stop_loss_pct: float = 0.05
    # 杠杆倍数
    leverage: float = 10.0
    # 信号融合 + 仓位 + 退出
    fusion: FusionConfig = field(default_factory=FusionConfig)
    sizing: SizingConfig = field(default_factory=SizingConfig)
    exit: ExitConfig = field(default_factory=ExitConfig)
    # 进化层
    optimizer: OptimizerConfig = field(default_factory=OptimizerConfig)
    protector: ProtectorConfig = field(default_factory=ProtectorConfig)
    regime: RegimeConfig = field(default_factory=RegimeConfig)
    symbol_filter: SymbolFilterConfig = field(default_factory=SymbolFilterConfig)


def _populate_dataclass(cls, raw: dict) -> object:
    """递归构建嵌套 dataclass，消除手写字段映射"""
    kwargs = {}
    for f in fields(cls):
        key = f.name
        if key not in raw:
            continue
        val = raw[key]
        # 如果值是 dict 且字段类型是 dataclass → 递归构建
        if isinstance(val, dict) and is_dataclass(f.type):
            kwargs[key] = _populate_dataclass(f.type, val)
        else:
            kwargs[key] = val
    return cls(**kwargs)


def load_config(path: str = "config.yaml") -> Config:
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    # 特殊处理 strategies（list[StrategyConfig]）
    strategies_raw = raw.pop("strategies", [])
    config = _populate_dataclass(Config, raw)
    config.strategies = [StrategyConfig(**s) for s in strategies_raw]
    return config
