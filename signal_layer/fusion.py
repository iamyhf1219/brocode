"""
信号融合层 — 收集多策略信号，进行排名、冷却和冲突消解。

优化点：
- Fusion 自身管理冷却（不与策略层 BaseStrategy._cooldowns 重复）
- 融合通过 SignalFusion._fuse 统一出口，策略自身的 cooldown 仅用于单策略限频
"""

import time
from data_layer.kline_engine import KlineEngine
from shared.app_state import Signal, AppState


class SignalFusion:
    def __init__(self, strategies: list, cooldown_bars: int = 1,
                 app_state: AppState = None):
        self.strategies = strategies
        self.cooldown_seconds = cooldown_bars * 60
        self.app_state = app_state
        self._cooldowns: dict[str, float] = {}

    async def process(self, symbol: str, engine: KlineEngine) -> list[Signal]:
        """对单个 symbol 运行所有策略，收集并融合信号"""
        signals = []
        for st in self.strategies:
            try:
                sig = await st.evaluate(symbol, engine)
                if sig is not None:
                    signals.append(sig)
            except Exception:
                pass
        return self._fuse(symbol, signals)

    def _fuse(self, symbol: str, signals: list[Signal]) -> list[Signal]:
        """融合 + 冷却 + 冲突消解"""
        if not signals:
            return []

        # 冷却检查
        last = self._cooldowns.get(symbol, 0)
        if time.time() - last < self.cooldown_seconds:
            return []

        # 按方向分组并加权
        long_conf = sum(s.confidence for s in signals if s.direction == "long")
        short_conf = sum(s.confidence for s in signals if s.direction == "short")

        # 选总置信度高的一侧，保留最高分信号
        winner = None
        if long_conf > short_conf:
            winner = max(
                (s for s in signals if s.direction == "long"),
                key=lambda s: s.confidence, default=None)
        elif short_conf > long_conf:
            winner = max(
                (s for s in signals if s.direction == "short"),
                key=lambda s: s.confidence, default=None)

        if winner is not None:
            winner.confidence = min(1.0, max(long_conf, short_conf))
            self._cooldowns[symbol] = time.time()
            return [winner]
        return []
