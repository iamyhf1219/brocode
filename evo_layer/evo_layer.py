"""
进化层编排 — 旁路消费成交记录，执行复盘和知识提取。

特性：
- 每笔成交记入 SQLite
- 每 10 笔成交触发一次复盘分析
- 复盘提取的规则自动写入知识库（内部通道）
- 进化层故障不影响交易主链路
"""

import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from .trade_review import TradeReview
from .know_base import KnowledgeBase


class EvoLayer:
    def __init__(self, trade_queue: asyncio.Queue,
                 param_queue: asyncio.Queue, app_state: AppState):
        self.trade_queue = trade_queue
        self.param_queue = param_queue
        self.app_state = app_state
        self.review = TradeReview()
        self.kb = KnowledgeBase()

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

            # 每 10 笔成交触发复盘
            trade_count = len(self.app_state.trades)
            if trade_count > 0 and trade_count % 10 == 0:
                try:
                    result = await self.review.review_session()
                    # 复盘规则 → 写入知识库（内部通道）
                    for rule in result["rules"]:
                        self.kb.add_internal(rule, 0.6)
                    # 同步到 AppState 供 Dashboard 展示
                    all_rules = self.kb.get_all_active()
                    async with self.app_state.lock:
                        self.app_state.kb_rules = [r["rule"] for r in all_rules]
                except Exception:
                    # 进化层异常不应影响交易主流程
                    pass
