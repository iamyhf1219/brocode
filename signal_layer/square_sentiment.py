"""
币安 Square 情绪策略 — 基于社交热度 + 情绪倾向生成信号。

信号逻辑：
- 情绪分数 > bullish_threshold 且提及数 > min_mentions → long
- 情绪分数 < bearish_threshold 且提及数 > min_mentions → short
- 提及数突增（> 历史均值 × spike_multiplier）→ 增强置信度

状态维护：
- 每个 symbol 保留最近 N 次情绪快照，用于计算突增信号
- 有独立的冷却计时器，与其他策略解耦
"""

import time
from collections import deque

from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class SquareSentimentStrategy(BaseStrategy):
    def __init__(self, name: str, params: dict):
        super().__init__(name, params)
        # 每个 symbol 的情绪历史 → [(timestamp, score, mentions)]
        self._history: dict[str, deque] = {}
        # 冷却：同 symbol 同方向最短间隔
        self._cooldown_sec = params.get("cooldown_seconds", 120)

    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        # 本策略不依赖 KlineEngine——Square 数据由外部推送触发
        # evaluate 只在信号层收到 Square 消息后调用
        return None  # 默认无信号，由 process_square_data 中触发

    def ingest_square_data(self, symbol: str, score: float, mentions: int,
                           bullish: float, bearish: float) -> Signal | None:
        """
        摄入 Square 情绪数据，判断是否产生交易信号。

        由 SignalLayer 在收到 square_mon 消息时调用。
        """
        if symbol not in self._history:
            self._history[symbol] = deque(maxlen=50)
        self._history[symbol].append({
            "ts": time.time(), "score": score, "mentions": mentions,
            "bullish": bullish, "bearish": bearish,
        })

        # 参数阈值
        bullish_th = self.params.get("bullish_threshold", 0.5)
        bearish_th = self.params.get("bearish_threshold", -0.5)
        min_mentions = self.params.get("min_mentions", 3)
        spike_mult = self.params.get("spike_multiplier", 3.0)

        # 冷却检查
        if self.is_cooldown(symbol, self._cooldown_sec):
            return None

        # 提及数不足 → 噪音，忽略
        if mentions < min_mentions:
            return None

        # 检测提及突增（注意力突然聚焦）
        spike = False
        history = self._history[symbol]
        if len(history) >= 5:
            recent = [history[i] for i in range(max(0, len(history)-6), len(history)-1)]
            avg_mentions = sum(h["mentions"] for h in recent) / len(recent) if recent else 0
            if avg_mentions > 0 and mentions > avg_mentions * spike_mult:
                spike = True

        # 置信度计算
        confidence = min(0.9, abs(score))  # 基础置信度 = 情绪强度
        if spike:
            confidence = min(1.0, confidence + 0.2)  # 突增加成

        # 看多信号
        if score >= bullish_th:
            self.set_cooldown(symbol)
            return Signal(
                symbol=symbol, direction="long",
                confidence=confidence, strategy=self.name,
                reason=(
                    f"Square看多 score={score:.2f} mentions={mentions}"
                    f"{' 突增' if spike else ''}"
                ),
            )

        # 看空信号
        if score <= bearish_th:
            self.set_cooldown(symbol)
            return Signal(
                symbol=symbol, direction="short",
                confidence=confidence, strategy=self.name,
                reason=(
                    f"Square看空 score={score:.2f} mentions={mentions}"
                    f"{' 突增' if spike else ''}"
                ),
            )

        return None

    def update_params(self, new_params: dict):
        super().update_params(new_params)
        self._cooldown_sec = self.params.get("cooldown_seconds", 120)
