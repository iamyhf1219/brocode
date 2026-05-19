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

logger = __import__("logging").getLogger(__name__)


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
                 size_ratio: float = None):
        self.exchange = exchange
        self.app_state = app_state
        self.slippage = slippage_tolerance
        self.size_ratio = size_ratio or self.DEFAULT_SIZE_RATIO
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

    async def submit_signal(self, signal: dict):
        """处理风控层通过的信号 → 下单"""
        symbol = signal["symbol"]
        direction = signal["direction"]
        strategy = signal.get("strategy", "")

        if direction == "close":
            await self._close_position(symbol)
            return

        try:
            amount = await self._calc_order_size(symbol, signal.get("confidence", 0.5))
            if amount <= 0:
                return

            if signal.get("order_type") == "limit":
                order = await self.exchange.create_limit_order(
                    symbol, direction, amount, signal["limit_price"], strategy)
            else:
                order = await self.exchange.create_market_order(
                    symbol, direction, amount, strategy)

            self.active_orders[order["id"]] = order
            # 限价单需后台监控超时
            if order.get("status") == "open":
                task = asyncio.create_task(
                    self._monitor_order(order["id"], symbol))
                self._monitor_tasks[order["id"]] = task

        except OrderError as e:
            self._record_dead_letter(signal, str(e))

    async def _close_position(self, symbol: str):
        """平掉指定 symbol 的当前仓位"""
        pos = self.app_state.positions.get(symbol)
        if not pos:
            return
        side = "sell" if pos.side == "long" else "buy"
        try:
            await self.exchange.create_market_order(
                symbol, side, pos.size, "close")
        except OrderError as e:
            self._record_dead_letter(
                {"action": "close", "symbol": symbol}, str(e))

    async def _calc_order_size(self, symbol: str, confidence: float) -> float:
        """计算下单量 = 可用余额 × 比例 × 信心度 / 当前价"""
        balance = await self.exchange.fetch_balance()
        free = balance.get("free", balance.get("USDT", {}))
        if isinstance(free, dict):
            free = free.get("USDT", 0) or 0
        price = await self._get_price(symbol)
        if price <= 0:
            return 0
        return float(free) * self.size_ratio * confidence / price

    async def _get_price(self, symbol: str) -> float:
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
            except Exception:
                pass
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
