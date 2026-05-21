"""
策略基类 — 所有策略的抽象父类。

定义 evaluate 接口 + 冷却机制 + 参数热更新。
每个策略实例专注于一种信号生成逻辑（EMA 交叉、热度分析、事件检测等）。
"""

from abc import ABC, abstractmethod
import time
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class BaseStrategy(ABC):
    def __init__(self, name: str, params: dict):
        self.name = name
        self.params = params
        # 每 symbol 最后触发信号的时间戳，用于冷却控制
        self._cooldowns: dict[str, float] = {}

    @abstractmethod
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        """
        评估当前市场状态，产生一个信号或返回 None（无信号）。

        Args:
            symbol: 交易对，如 "BTC/USDT"
            engine: K 线引擎实例，提供 bars/closes/ema 等数据方法

        Returns:
            Signal 对象，或 None（不满足条件 / 预热未完成）
        """
        ...

    def update_params(self, new_params: dict):
        """热更新策略参数（由进化层触发）"""
        self.params.update(new_params)

    def is_cooldown(self, symbol: str, cooldown_sec: float) -> bool:
        """检查该 symbol 是否在冷却期内"""
        last = self._cooldowns.get(symbol, 0)
        return (time.time() - last) < cooldown_sec

    def set_cooldown(self, symbol: str):
        """记录本次信号触发时间，锁定冷却期"""
        self._cooldowns[symbol] = time.time()

    async def evaluate_exit(self, symbol: str, engine: KlineEngine,
                            position) -> Signal | None:
        """评估是否应退出当前持仓。默认返回 None（子类可选实现）。"""
        return None
