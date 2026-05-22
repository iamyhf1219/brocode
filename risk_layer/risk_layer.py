"""
风控层编排 — 消费信号队列，过风控，通过后推入订单队列。

特性：
- 熔断器拦截：熔断打开时所有开仓信号被拒绝
- 三级风控：日亏损 / 总敞口 / 单币仓位
- 风控层异常 → 向上抛（不得容错，安全第一）
"""

import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from shared.exceptions import BroCodeError
from .risk_mgr import RiskManager
from .circuit_breaker import CircuitBreaker


class RiskLayer:
    def __init__(self, config, signal_queue: asyncio.Queue,
                 order_queue: asyncio.Queue, app_state: AppState):
        self.signal_queue = signal_queue
        self.order_queue = order_queue
        self.risk_mgr = RiskManager(config, app_state)
        self.cb = CircuitBreaker(config.risk.circuit_breaker_pct)
        self.app_state = app_state

    async def run(self):
        while True:
            msg = await self.signal_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type != MsgType.SIGNAL:
                continue

            try:
                # 更新断路器净值快照
                p = self.app_state.latest_portfolio
                if p is not None:
                    self.cb.update_balance(p.total_equity)
                # 第一道门：熔断器
                self.cb.check()
                # 第二道门：三级风控
                await self.risk_mgr.check_signal(msg.payload)
                # 通过 → 推入执行层队列
                await self.order_queue.put(msg)
            except BroCodeError:
                # 风控拦截：记录日志
                import logging
                logging.getLogger(__name__).info("信号被风控拦截")
                pass
            # 注：非 BroCodeError 会向上抛，触发 TaskGroup 全线停机
