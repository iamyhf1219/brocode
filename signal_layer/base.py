"""策略基类 — evaluate 接口、冷却机制、参数热更新。"""

from abc import ABC, abstractmethod
import time
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class BaseStrategy(ABC):
    def __init__(self, name: str, params: dict):
        self.name = name
        self.params = params
        self._cooldowns: dict[str, float] = {}

    @abstractmethod
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        ...

    def update_params(self, new_params: dict):
        self.params.update(new_params)

    def is_cooldown(self, symbol: str, cooldown_sec: float) -> bool:
        last = self._cooldowns.get(symbol, 0)
        return (time.time() - last) < cooldown_sec

    def set_cooldown(self, symbol: str):
        self._cooldowns[symbol] = time.time()

    async def evaluate_exit(self, symbol: str, engine: KlineEngine,
                            position) -> Signal | None:
        return None

    def describe(self) -> dict | None:
        return None
