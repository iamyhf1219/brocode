"""
执行层编排 — 消费订单队列，管理仓位和止损。

特性：
- 启动时 reconcile 重建持仓/挂单状态
- 后台止损巡检协程独立运行
- 支持 paper/live 双模式切换
"""

import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from .exchange import Exchange
from .paper_exchange import PaperExchange
from .order_mgr import OrderManager
from .pos_mgr import PositionManager
from .stop_loss import StopLossManager


class ExecLayer:
    def __init__(self, config, order_queue: asyncio.Queue,
                 trade_queue: asyncio.Queue, app_state: AppState):
        # 根据 config.mode 选择实盘/模拟交易所
        if config.mode == "paper":
            self.exchange = PaperExchange()
        else:
            self.exchange = Exchange(config)
        self.order_queue = order_queue
        self.trade_queue = trade_queue
        self.app_state = app_state
        self.order_mgr = OrderManager(
            self.exchange, app_state, config.risk.slippage_tolerance)
        self.pos_mgr = PositionManager(app_state)
        stop_loss_pct = getattr(config, "default_stop_loss_pct", 0.02)
        self.stop_loss = StopLossManager(app_state, self.exchange, stop_loss_pct)

    async def reconcile(self):
        """启动时重建：拉取交易所实际持仓 + 活跃订单"""
        await self.pos_mgr.reconcile(self.exchange)
        await self.order_mgr.reconcile()

    async def run(self):
        # 后台协程：止损巡检（独立运行，不跟随订单队列）
        asyncio.create_task(self.stop_loss.run())

        while True:
            msg = await self.order_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type != MsgType.SIGNAL:
                continue
            await self.order_mgr.submit_signal(msg.payload)

    async def close(self):
        await self.exchange.close()
