"""
执行层编排 — 消费订单队列，管理仓位、止损和资产跟踪。

特性：
- 启动时 reconcile 重建持仓/挂单状态
- 后台止损巡检 + 资产快照协程独立运行
- 支持 paper/testnet/live 三模式切换
"""

import asyncio
import time
from shared.message import Message, MsgType
from shared.app_state import AppState, Position
from .exchange import Exchange
from .paper_exchange import PaperExchange
from .order_mgr import OrderManager
from .pos_mgr import PositionManager
from .stop_loss import StopLossManager
from .portfolio_tracker import PortfolioTracker


class ExecLayer:
    def __init__(self, config, order_queue: asyncio.Queue,
                 trade_queue: asyncio.Queue, app_state: AppState,
                 kline_engine=None):
        # 根据 config.mode 选择交易所
        if config.mode == "paper":
            init_balance = getattr(config, "initial_balance", 10000)
            self.exchange = PaperExchange(initial_balance=init_balance, kline_engine=kline_engine)
        else:
            self.exchange = Exchange(config)  # testnet / live 共用 Exchange
        self.order_queue = order_queue
        self.trade_queue = trade_queue
        self.app_state = app_state
        sizing_cfg = getattr(config, "sizing", None)
        exit_cfg = getattr(config, "exit", None)
        self.order_mgr = OrderManager(
            self.exchange, app_state, config.risk.slippage_tolerance,
            kline_engine=kline_engine, sizing_config=sizing_cfg,
            exit_config=exit_cfg, leverage=config.leverage)
        self.pos_mgr = PositionManager(app_state, db_path="brocode_trades.db")
        stop_loss_pct = getattr(config, "default_stop_loss_pct", 0.02)
        self.stop_loss = StopLossManager(
            app_state, self.exchange, stop_loss_pct,
            exit_config=exit_cfg, kline_engine=kline_engine)
        self.portfolio_tracker = PortfolioTracker(
            app_state, self.exchange, kline_engine=kline_engine)
        self._stop_task = None
        self._tracker_task = None

    async def reconcile(self):
        """启动时重建：拉取余额 + 持仓 + 活跃订单"""
        # 1. 拉取余额 → 风控计算基准
        try:
            balance = await self.exchange.fetch_balance()
            if balance:
                usdt = balance.get("USDT")
                if isinstance(usdt, dict):
                    self.app_state.initial_balance = float(
                        usdt.get("total", usdt.get("free", 0)) or 0)
                elif isinstance(usdt, (int, float)) and usdt > 0:
                    self.app_state.initial_balance = float(usdt)
                else:
                    # PaperExchange format: {"total": {"USDT": N}, "free": {...}}
                    total = balance.get("total", {})
                    if isinstance(total, dict):
                        self.app_state.initial_balance = float(
                            total.get("USDT", 0) or 0)
        except Exception as e:
            logger.warning("初始余额获取失败: %s", e)
        # 2. 拉取持仓
        await self.pos_mgr.reconcile(self.exchange)
        # 3. 从 SQLite 恢复历史平仓记录
        await self.pos_mgr.reconcile_closed_positions()
        # 4. 拉取活跃订单
        await self.order_mgr.reconcile()

    async def run(self):
        # 后台协程：止损巡检 + 资产跟踪
        self._stop_task = asyncio.create_task(self.stop_loss.run())
        self._tracker_task = asyncio.create_task(self.portfolio_tracker.run())

        while True:
            msg = await self.order_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type != MsgType.SIGNAL:
                continue
            trade = await self.order_mgr.submit_signal(msg.payload)
            if trade is not None:
                symbol = trade.get("symbol", msg.payload["symbol"])
                # 开仓前获取 trade_id → 平仓时复用相同 ID
                pos = self.app_state.positions.get(symbol)
                trade_id = pos.trade_id if pos else (
                    f"{symbol}_{int(time.time() * 1_000_000)}"
                )
                # 先更新仓位状态（记录 ClosedPosition / 更新持仓）
                await self.pos_mgr.on_trade(trade)
                # 推送 trade_queue（进化层消费），包含 PnL
                payload = {
                    "id": trade_id,
                    "symbol": symbol,
                    "side": trade.get("side", msg.payload.get("direction", "")),
                    "price": trade.get("price", trade.get("fill_price", 0)),
                    "amount": trade.get("amount", trade.get("filled", 0)),
                    "cost": trade.get("cost", 0),
                    "strategy": msg.payload.get("strategy", ""),
                    "reason": msg.payload.get("reason", ""),
                    "opened_at": pos.opened_at if pos else time.time(),
                }
                direction = msg.payload.get("direction", "")
                if direction in ("exit_long", "exit_short", "close"):
                    payload["closed_at"] = time.time()
                    if self.app_state.closed_positions:
                        last = self.app_state.closed_positions[-1]
                        payload["pnl"] = last.pnl
                        payload["pnl_pct"] = last.pnl_pct
                    payload["exit_reason"] = msg.payload.get("reason", "")
                await self.trade_queue.put(Message(
                    type=MsgType.TRADE, payload=payload, source="exec_layer"))

    async def close(self):
        for task in [self._stop_task, self._tracker_task]:
            if task and not task.done():
                task.cancel()
        await self.exchange.close()
