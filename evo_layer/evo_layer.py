"""
进化层编排 — 旁路消费成交记录，执行复盘、信号质量追踪和自适应权重调整。

特性：
- 每笔成交记入 SQLite
- 检测平仓后记录各策略 PnL → SignalQualityTracker
- 每 10 笔成交触发：复盘规则提取 + 自适应权重调整
- 权重通过 AppState.fusion_weights 同步给信号融合层
- 进化层故障不影响交易主链路
"""

import asyncio
import logging
from shared.message import Message, MsgType
from shared.app_state import AppState
from .trade_review import TradeReview
from .know_base import KnowledgeBase
from .signal_tracker import SignalQualityTracker
from .weight_adapter import WeightAdapter
from .loss_protector import LossProtector
from .param_optimizer import ParameterOptimizer

logger = logging.getLogger(__name__)


class EvoLayer:
    def __init__(self, trade_queue: asyncio.Queue,
                 param_queue: asyncio.Queue, app_state: AppState,
                 config=None, strategies: list = None):
        self.trade_queue = trade_queue
        self.param_queue = param_queue
        self.app_state = app_state
        self.review = TradeReview()
        self.kb = KnowledgeBase()
        self.tracker = SignalQualityTracker()
        self.strategies = strategies or []

        fusion_config = config.fusion if config else None
        if fusion_config:
            self.adapter = WeightAdapter(dict(fusion_config.weights))
        else:
            self.adapter = WeightAdapter({
                "ema_cross": 0.30, "heat": 0.40, "event": 0.30,
                "square_sentiment": 0.00,
            })

        # 连续亏损保护器
        protector_cfg = config.protector if config else None
        if protector_cfg:
            self.protector = LossProtector(
                initial_risk=app_state.risk_per_trade,
                max_consecutive=protector_cfg.max_consecutive_losses,
                decay=protector_cfg.risk_decay,
                recovery=protector_cfg.risk_recovery,
            )
        else:
            self.protector = LossProtector(initial_risk=app_state.risk_per_trade)

        # 参数优化器
        optimizer_cfg = config.optimizer if config else None
        self.optimizer = ParameterOptimizer(
            self.strategies, app_state, optimizer_cfg,
        )

        self._closed_count = 0

    async def run(self):
        while True:
            msg = await self.trade_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type != MsgType.TRADE:
                continue

            # 记录每笔成交
            await self.review.record_trade(msg.payload)
            await self.app_state.add_trade(msg.payload)

            # 检查新的平仓记录 → 信号质量追踪
            await self._track_closed_positions()

            # 每 10 笔成交触发复盘 + 权重调整
            trade_count = len(self.app_state.trades)
            if trade_count > 0 and trade_count % 10 == 0:
                try:
                    await self._review_and_adapt()
                except Exception:
                    pass

    async def _track_closed_positions(self):
        """检测新的平仓记录，录入 SignalQualityTracker + Protector + Optimizer"""
        async with self.app_state.lock:
            closed = list(self.app_state.closed_positions)
        new_entries = closed[self._closed_count:]
        for cp in new_entries:
            if cp.strategy:
                self.tracker.record(cp.strategy, cp.pnl)
            # 连续亏损保护
            self.protector.on_trade(cp.pnl)
            # 参数优化器
            self.optimizer.record_trade(cp.strategy, cp.pnl, cp.pnl_pct)
        self._closed_count = len(closed)

        # 同步风险敞口到 AppState
        if self.protector.current_risk != self.app_state.risk_per_trade:
            async with self.app_state.lock:
                self.app_state.risk_per_trade = self.protector.current_risk

    async def _review_and_adapt(self):
        """复盘 + 权重自适应调整"""
        # 1. 复盘分析 → 知识库规则
        result = await self.review.review_session()
        for rule in result["rules"]:
            self.kb.add_internal(rule, 0.6)
        all_rules = self.kb.get_all_active()
        async with self.app_state.lock:
            self.app_state.kb_rules = [r["rule"] for r in all_rules]

        # 2. 自适应权重调整
        new_weights = self.adapter.adapt(self.tracker)
        async with self.app_state.lock:
            self.app_state.fusion_weights = new_weights
        logger.info(
            "权重自适应调整: %s",
            {k: round(v, 3) for k, v in new_weights.items()},
        )
