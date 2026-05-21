"""
信号层编排 — 双通道消费（K线 + Square 情绪），运行策略，产出交易信号。

流程：
1. 从 kline_queue 消费消息
   - K 线消息 → 喂入 KlineEngine → 运行趋势/热度/事件策略
   - Square 消息 → 直接投喂 SquareSentimentStrategy
2. 信号经 Fusion 融合/冷却后 → 推入 signal_queue
3. 同步更新 AppState 供 Dashboard 展示
"""

import asyncio
import time
from shared.message import Message, MsgType
from shared.app_state import AppState
from data_layer.kline_engine import KlineEngine
from .base import BaseStrategy
from .fusion import SignalFusion


class SignalLayer:
    def __init__(self, config, kline_queue: asyncio.Queue,
                 signal_queue: asyncio.Queue, engine: KlineEngine,
                 app_state: AppState):
        self.config = config
        self.kline_queue = kline_queue
        self.signal_queue = signal_queue
        self.engine = engine
        self.app_state = app_state
        # 按 config 加载启用的策略
        self.strategies = self._init_strategies()
        # Square 情绪策略独立持有引用（不走 KlineEngine 路径）
        self.square_strategy = None
        for st in self.strategies:
            if st.name == "square_sentiment":
                self.square_strategy = st
                break
        # Fusion 管理 K 线类策略（趋势/热度/事件）
        kline_strategies = [s for s in self.strategies if s.name != "square_sentiment"]
        self.fusion = SignalFusion(kline_strategies, config, app_state)

    def _init_strategies(self) -> list[BaseStrategy]:
        """根据 config.yaml 的 strategies 段实例化策略"""
        from .trend import EMATrendStrategy
        from .heat import HeatStrategy
        from .event import EventStrategy
        from .square_sentiment import SquareSentimentStrategy

        registry = {
            "ema_cross": EMATrendStrategy,
            "heat": HeatStrategy,
            "event": EventStrategy,
            "square_sentiment": SquareSentimentStrategy,
        }
        strategies = []
        for sc in self.config.strategies:
            if not sc.enabled:
                continue
            cls = registry.get(sc.name)
            if cls:
                strategies.append(cls(sc.name, sc.params))
        return strategies

    async def run(self):
        """主循环：双通道消费（K线 + Square情绪）"""
        import logging
        logger = logging.getLogger(__name__)
        kline_count = 0
        while True:
            msg = await self.kline_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break

            # === 通道 1：Square 情绪数据（不经过 KlineEngine）===
            if msg.type == MsgType.SENTIMENT:
                await self._handle_square(msg)
                continue

            if msg.type != MsgType.KLINE:
                continue

            # === 通道 2：K 线数据（喂入引擎 → 策略）===
            self.engine.ingest(msg.payload)
            kline_count += 1
            if kline_count % 60 == 0:
                logger.info(
                    f"已处理 {kline_count} 根K线 | %s %s 收 %s",
                    msg.payload["symbol"], msg.payload["timeframe"],
                    msg.payload["close"],
                )

            symbol = msg.payload["symbol"]

            # 只对暖机完成的 symbol 评估
            if not self.engine.is_warm(symbol, self.config.timeframes[0]):
                continue

            # 运行 K 线策略融合
            signals = await self.fusion.process(symbol, self.engine)
            await self._emit_signals(signals)

    async def _handle_square(self, msg: Message):
        """
        处理 Square 情绪数据。

        数据 shape：
        {
            "symbol": "BTC/USDT",
            "source": "square_mon",
            "type": "sentiment",
            "score": 0.65,       # 情绪分数（正=看多，负=看空）
            "mentions": 12,      # 提及次数
            "bullish": 1.8,
            "bearish": 0.3,
            "top_posts": [...],
            "timestamp": 1716000000000,
        }
        """
        if self.square_strategy is None:
            return
        payload = msg.payload
        symbol = payload["symbol"]

        # 存储热度数据到 AppState → Dashboard 实时展示
        async with self.app_state.lock:
            self.app_state.square_sentiments[symbol] = {
                "score": payload["score"],
                "mentions": payload["mentions"],
                "bullish": payload["bullish"],
                "bearish": payload["bearish"],
                "timestamp": payload.get("timestamp", time.time()),
            }

        sig = self.square_strategy.ingest_square_data(
            symbol=symbol,
            score=payload["score"],
            mentions=payload["mentions"],
            bullish=payload["bullish"],
            bearish=payload["bearish"],
        )
        if sig is not None:
            await self._emit_signals([sig])

    async def _emit_signals(self, signals: list):
        """将信号推入下游队列 + 更新 Dashboard"""
        for sig in signals:
            await self.signal_queue.put(Message(
                type=MsgType.SIGNAL,
                payload={
                    "symbol": sig.symbol,
                    "direction": sig.direction,
                    "confidence": sig.confidence,
                    "strategy": sig.strategy,
                    "reason": sig.reason,
                },
                source="signal_layer",
            ))
            await self.app_state.add_signal(sig)
