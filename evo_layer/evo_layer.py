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
import time
import logging
from shared.message import Message, MsgType
from shared.app_state import AppState, StrategyRule
from shared.config import DEFAULT_FUSION_WEIGHTS
from .trade_review import TradeReview
from .know_base import KnowledgeBase
from .signal_tracker import SignalQualityTracker
from .weight_adapter import WeightAdapter
from .loss_protector import LossProtector
from .param_optimizer import ParameterOptimizer
from .strategy_board import StrategyBoard
from .review_board import ReviewBoard

logger = logging.getLogger(__name__)


class EvoLayer:
    def __init__(self, trade_queue: asyncio.Queue,
                 param_queue: asyncio.Queue, app_state: AppState,
                 config=None, strategies: list = None,
                 kline_engine=None):
        self.trade_queue = trade_queue
        self.param_queue = param_queue
        self.app_state = app_state
        self.review = TradeReview()
        self.kb = KnowledgeBase()
        # 启动时从数据库加载已有规则到内存
        all_rules = self.kb.get_all_active()
        if all_rules:
            app_state.kb_rules = [r["rule"] for r in all_rules]
            app_state.kb_groups = self.kb.get_grouped()
        self.tracker = SignalQualityTracker()
        self.strategies = strategies or []

        # 策略规则板（知识库 + 复盘反馈 → 策略规则）
        self.strategy_board = StrategyBoard(app_state)
        # 交易复盘引擎（每笔平仓 → 分析 → 改进规则）
        self.review_board = ReviewBoard(app_state, kline_engine=kline_engine)

        fusion_config = config.fusion if config else None
        if fusion_config:
            self.adapter = WeightAdapter(dict(fusion_config.weights))
        else:
            self.adapter = WeightAdapter(dict(DEFAULT_FUSION_WEIGHTS))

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
                except Exception as e:
                    logger.error("复盘+权重调整异常: %s", e)

    async def _track_closed_positions(self):
        """检测新的平仓记录，录入 SignalQualityTracker + Protector + Optimizer + ReviewBoard"""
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
            # 交易复盘分析 → 生成改进规则注入策略板
            record = self.review_board.analyze(cp)
            if record and record.improvement_rule:
                rule_id = f"review_{cp.strategy}_{int(time.time())}"
                rule = StrategyRule(
                    id=rule_id,
                    name=f"复盘改进: {cp.strategy}",
                    category="exit" if "止盈" in record.improvement_rule or "止损" in record.improvement_rule else "entry",
                    condition=f"复盘 {cp.symbol} 交易发现: {record.weaknesses[0] if record.weaknesses else '未知'}",
                    action=record.improvement_rule,
                    confidence_modifier=0.05,
                    source="review",
                    source_detail=cp.strategy,
                    created_at=time.time(),
                )
                self.strategy_board.add_rule(rule)
                self.app_state.kb_rules.append(f"[复盘改进] {record.improvement_rule}")
        self._closed_count = len(closed)

        # 同步风险敞口到 AppState
        if self.protector.current_risk != self.app_state.risk_per_trade:
            async with self.app_state.lock:
                self.app_state.risk_per_trade = self.protector.current_risk

    async def _review_and_adapt(self):
        """复盘 + 权重自适应调整"""
        # 1. 复盘分析 → 策略级警告存入 AppState（展示在复盘板）
        result = await self.review.review_session()
        async with self.app_state.lock:
            self.app_state.review_warnings = result.get("rules", [])
            all_rules = self.kb.get_all_active()
            self.app_state.kb_rules = [r["rule"] for r in all_rules]
            self.app_state.kb_groups = self.kb.get_grouped()

        # 2. 自适应权重调整
        new_weights = self.adapter.adapt(self.tracker)
        async with self.app_state.lock:
            self.app_state.fusion_weights = new_weights
        logger.info(
            "权重自适应调整: %s",
            {k: round(v, 3) for k, v in new_weights.items()},
        )
