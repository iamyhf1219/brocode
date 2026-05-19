"""
配置管理 — 从 YAML 加载，支持静态段（需重启）和动态段（热加载）。

优化点：
- 消除 load_config 中的字段重复（用 dataclass fields 自动匹配）
- 支持嵌套 dataclass 自动构建
"""

import yaml
from dataclasses import dataclass, field, fields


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


@dataclass
class Config:
    mode: str = "paper"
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
    default_stop_loss_pct: float = 0.02


def _populate_dataclass(cls, raw: dict) -> object:
    """递归构建嵌套 dataclass，消除手写字段映射"""
    kwargs = {}
    for f in fields(cls):
        key = f.name
        if key not in raw:
            continue
        val = raw[key]
        # 如果值是 dict 且字段类型是 dataclass → 递归构建
        if isinstance(val, dict) and hasattr(f.type, "__dataclass_fields__"):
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
