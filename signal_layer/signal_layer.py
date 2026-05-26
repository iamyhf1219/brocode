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
from .symbol_filter import SymbolFilter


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
        # Fusion 管理 K 线类策略（趋势/热度/事件/结构/拐点）
        kline_strategies = [s for s in self.strategies if s.name != "square_sentiment"]
        from .regime_filter import RegimeFilter
        self.regime_filter = RegimeFilter(config, app_state, engine)
        self.fusion = SignalFusion(kline_strategies, config, app_state,
                                   regime_filter=self.regime_filter)

        # 成交量预筛选器
        filter_cfg = getattr(config, 'symbol_filter', None)
        filter_kwargs = {
            "enabled": filter_cfg.enabled,
            "min_notional_5m": filter_cfg.min_notional_5m,
            "vol_spike_ratio": filter_cfg.vol_spike_ratio,
            "max_symbols": filter_cfg.max_symbols,
            "cache_seconds": filter_cfg.cache_seconds,
        } if filter_cfg else {}
        self.symbol_filter = SymbolFilter(engine, filter_kwargs)

        # 自动注册所有策略元数据到策略板
        self._register_strategy_rules()

    def _init_strategies(self) -> list[BaseStrategy]:
        """根据 config.yaml 的 strategies 段实例化策略"""
        from .trend import EMATrendStrategy
        from .heat import HeatStrategy
        from .event import EventStrategy
        from .square_sentiment import SquareSentimentStrategy
        from .structure import StructureStrategy
        from .inflection import InflectionStrategy

        registry = {
            "ema_cross": EMATrendStrategy,
            "heat": HeatStrategy,
            "event": EventStrategy,
            "square_sentiment": SquareSentimentStrategy,
            "structure": StructureStrategy,
            "inflection": InflectionStrategy,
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

            # 成交量预筛选：过滤低流动性币种
            active = self.symbol_filter.get_active_symbols(self.config.symbols)
            if symbol not in active:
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
        if sig is None:
            return

        # 检查已有持仓：同向跳过，反向需极强信号才触发
        pos = self.app_state.positions.get(symbol)
        if pos is not None:
            if pos.side == sig.direction:
                return  # 已持有同向仓位，跳过
            # 反向信号：需更高阈值才触发（score > 0.7 或 < -0.7）
            if abs(payload["score"]) < 0.7:
                return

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

    def _register_strategy_rules(self):
        """自动收集策略+过滤器的元数据，注册到策略板。后续新增策略只需实现 describe()。"""
        import time as _time
        from shared.app_state import StrategyRule

        existing_ids = {r.id for r in self.app_state.strategy_rules}
        now = _time.time()

        # 1. 从各策略收集（每个策略通过 describe() 声明自身）
        for st in self.strategies:
            meta = st.describe()
            if meta is None:
                continue
            rule_id = f"strategy_{st.name}"
            if rule_id in existing_ids:
                continue
            self.app_state.strategy_rules.append(StrategyRule(
                id=rule_id,
                name=meta["name"],
                category=meta["category"],
                condition=meta["condition"],
                action=meta["action"],
                confidence_modifier=meta.get("confidence_modifier", 0.0),
                source=meta.get("source", "knowledge"),
                source_detail=meta.get("source_detail", ""),
                created_at=now,
                enabled=True,
            ))

        # 2. 从 RegimeFilter 收集（过滤类规则）
        from .regime_filter import RegimeFilter
        for meta in RegimeFilter.describe_rules(self.config):
            rule_id = f"filter_{meta['name']}"
            if rule_id in existing_ids:
                continue
            self.app_state.strategy_rules.append(StrategyRule(
                id=rule_id,
                name=meta["name"],
                category=meta["category"],
                condition=meta["condition"],
                action=meta["action"],
                confidence_modifier=meta.get("confidence_modifier", 0.0),
                source=meta.get("source", "knowledge"),
                source_detail=meta.get("source_detail", ""),
                created_at=now,
                enabled=meta.get("enabled", True),
            ))

        # 3. 三份分仓法（配置驱动，非策略）
        sizing_mode = getattr(self.config.sizing, 'mode', 'risk_pct')
        sid = "sizing_three_part"
        if sid not in existing_ids:
            self.app_state.strategy_rules.append(StrategyRule(
                id=sid,
                name="浪浪·三份分仓法",
                category="sizing",
                condition="启用 three_part 模式时生效",
                action="每次开仓量 = 可用资金 / 3 / 当前价，固定分仓不随盈亏变化",
                confidence_modifier=0.0,
                source="knowledge", source_detail="bit浪浪",
                created_at=now,
                enabled=(sizing_mode == "three_part"),
            ))
