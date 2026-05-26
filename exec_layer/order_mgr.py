"""
订单管理器 — 订单生命周期状态机 + 幂等保护 + 超时降级。

优化点：
- _monitor_tasks 泄漏修复（完成后自动移除）
- 死信队列写 SQLite 持久化（重启不丢失）
- 下单量计算参数从 config 读取
"""

import asyncio
import time
import json
import sqlite3
from enum import StrEnum
from shared.exceptions import OrderError
from shared.app_state import AppState

import logging
logger = logging.getLogger(__name__)


class OrderStatus(StrEnum):
    PENDING = "pending"
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELED = "canceled"
    EXPIRED = "expired"
    REJECTED = "rejected"


class OrderManager:
    # 默认下单比例（可用余额的百分比）
    DEFAULT_SIZE_RATIO = 0.1

    def __init__(self, exchange, app_state: AppState,
                 slippage_tolerance: float = 0.005,
                 size_ratio: float = None, kline_engine=None,
                 sizing_config=None, exit_config=None, leverage: float = 1.0):
        self.exchange = exchange
        self.app_state = app_state
        self.slippage = slippage_tolerance
        self.size_ratio = size_ratio or self.DEFAULT_SIZE_RATIO
        self.kline_engine = kline_engine
        self.sizing = sizing_config
        self._exit_cfg = exit_config
        self._leverage = leverage
        self.active_orders: dict[str, dict] = {}
        self.dead_letter: list[dict] = []
        self._monitor_tasks: dict[str, asyncio.Task] = {}
        self._dead_letter_db = "brocode_dead_letter.db"
        self._init_dead_letter_db()

    def _init_dead_letter_db(self):
        """死信持久化到 SQLite"""
        with sqlite3.connect(self._dead_letter_db) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS dead_letters (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    signal TEXT, error TEXT, timestamp REAL
                )
            """)

    _DIR_TO_SIDE = {"long": "buy", "exit_short": "buy"}

    @staticmethod
    def _dir_to_side(direction: str) -> str:
        return OrderManager._DIR_TO_SIDE.get(direction, "sell")

    async def submit_signal(self, signal: dict) -> dict | None:
        """处理风控层通过的信号 → 下单，返回成交记录（paper 模式立即成交）"""
        symbol = signal["symbol"]
        direction = signal["direction"]
        strategy = signal.get("strategy", "")

        if direction in ("close", "exit_long", "exit_short"):
            trade = await self._close_position(symbol)
            return trade

        side = self._dir_to_side(direction)

        try:
            amount = await self._calc_order_size(symbol, signal.get("confidence", 0.5))
            if amount <= 0:
                return None

            exchange_params = {"leverage": self._leverage}
            if signal.get("order_type") == "limit":
                order = await self.exchange.create_limit_order(
                    symbol, side, amount, signal["limit_price"], strategy,
                    params=exchange_params)
            else:
                order = await self.exchange.create_market_order(
                    symbol, side, amount, strategy, params=exchange_params)

            order["reason"] = signal.get("reason", "")
            order["strategy"] = strategy
            self.active_orders[order["id"]] = order
            # 限价单需后台监控超时
            if order.get("status") == "open":
                task = asyncio.create_task(
                    self._monitor_order(order["id"], symbol))
                self._monitor_tasks[order["id"]] = task

            return order

        except (OrderError, ValueError) as e:
            self._record_dead_letter(signal, str(e))
            return None

    async def _close_position(self, symbol: str) -> dict | None:
        pos = self.app_state.positions.get(symbol)
        if not pos:
            return None
        side = "sell" if pos.side == "long" else "buy"
        lev = getattr(pos, 'leverage', 1.0) or 1.0
        try:
            trade = await self.exchange.create_market_order(
                symbol, side, pos.size, "close",
                params={"leverage": lev, "margin_locked": getattr(pos, 'margin_locked', 0)})
            return trade
        except OrderError as e:
            self._record_dead_letter(
                {"action": "close", "symbol": symbol}, str(e))
            return None

    async def _calc_order_size(self, symbol: str, confidence: float) -> float:
        price = await self._get_price(symbol)
        if price <= 0:
            return 0

        # 杠杆模式：风险资金 / 止损距离 = 仓位价值，保证金 = 仓位价值 / 杠杆
        if self._leverage > 1.0:
            balance = await self.exchange.fetch_balance()
            free = balance.get("free", balance.get("USDT", {}))
            if isinstance(free, dict):
                free = free.get("USDT", 0) or 0
            capital = float(free)
            if capital < 10:
                return 0
            stop_pct = getattr(self._exit_cfg, 'trailing_stop_pct', 0.05)
            risk_capital = capital * self.app_state.risk_per_trade * confidence
            position_value = risk_capital / stop_pct
            position_value = min(position_value, capital * self._leverage)
            margin = position_value / self._leverage
            if margin > capital:
                return 0
            return position_value / price

        if self.sizing is not None and self.kline_engine is not None:
            balance = await self.exchange.fetch_balance()
            free = balance.get("free", balance.get("USDT", {}))
            if isinstance(free, dict):
                free = free.get("USDT", 0) or 0
            capital = float(free)
            if capital < 10:
                return 0

            # 三份分仓法：每次开仓 = 可用资金 / 3
            if getattr(self.sizing, 'mode', 'risk_pct') == 'three_part':
                return (capital / 3) / price

            atr = self.kline_engine.atr(
                symbol, self.sizing.atr_timeframe, self.sizing.atr_period)
            if atr > 0:
                risk_pct = self.app_state.risk_per_trade
                risk_capital = capital * risk_pct * confidence
                stop_distance = atr * self.sizing.stop_atr_multiplier
                amount = risk_capital / stop_distance
                # 现货下单量上限：风险资金 / 当前价
                max_amount = risk_capital / price
                return min(amount, max_amount)

        # 回退：固定比例公式（使用 AppState 的 risk_per_trade）
        balance = await self.exchange.fetch_balance()
        free = balance.get("free", balance.get("USDT", {}))
        if isinstance(free, dict):
            free = free.get("USDT", 0) or 0
        capital = float(free)
        if capital < 10:
            return 0
        return capital * self.app_state.risk_per_trade * confidence / price

    async def _get_price(self, symbol: str) -> float:
        # paper 模式优先从 KlineEngine 拿最新价（避免 PaperExchange._last_price 为 0）
        if self.kline_engine is not None:
            closes = self.kline_engine.closes(symbol, "1m", 1)
            if closes:
                return closes[-1]
        ticker = await self.exchange.fetch_ticker(symbol)
        return ticker.get("last", 0) or 0

    async def _monitor_order(self, order_id: str, symbol: str,
                             timeout: float = 30):
        """监控限价单状态，超时撤单"""
        try:
            elapsed = 0
            while elapsed < timeout:
                await asyncio.sleep(3)
                elapsed += 3
                try:
                    order = await self.exchange.fetch_order(order_id, symbol)
                except Exception:
                    continue
                status = order.get("status", "")
                if status in ("closed", "filled", "canceled", "expired", "rejected"):
                    return
            # 超时撤单
            try:
                await self.exchange.cancel_order(order_id, symbol)
            except Exception as e:
                logger.warning("撤单异常 %s: %s", order_id, e)
        finally:
            self.active_orders.pop(order_id, None)
            self._monitor_tasks.pop(order_id, None)  # 防止 Task 引用泄漏

    def _record_dead_letter(self, signal: dict, error: str):
        """记录死信到内存 + SQLite"""
        record = {"signal": signal, "error": error, "timestamp": time.time()}
        self.dead_letter.append(record)
        # 持久化（不阻塞主流程）
        try:
            with sqlite3.connect(self._dead_letter_db) as conn:
                conn.execute(
                    "INSERT INTO dead_letters (signal, error, timestamp) VALUES (?,?,?)",
                    (json.dumps(signal), error, record["timestamp"]),
                )
        except Exception:
            pass

    async def reconcile(self):
        """启动时重建活跃订单列表"""
        try:
            orders = await self.exchange.fetch_open_orders()
            for o in orders:
                self.active_orders[o["id"]] = o
        except Exception:
            pass
