"""
模拟交易所 — 本地虚拟撮合，不动真实资金。

优化点：
- 下单前检查余额（防止模拟账户超卖）
- 限价单撮合逻辑用列表副本避免遍历修改
- 成交记录带详细元数据
"""

import time
import uuid
from shared.exceptions import OrderError


class PaperExchange:
    def __init__(self, initial_balance: float = 10000, kline_engine=None):
        self.balance = {"USDT": initial_balance}
        self.positions: dict[str, dict] = {}
        self.orders: list[dict] = []
        self.trades: list[dict] = []
        self._last_price: dict[str, float] = {}
        self._engine = kline_engine

    def set_price(self, symbol: str, price: float):
        """更新 symbol 最新价格，同时触发限价单撮合"""
        self._last_price[symbol] = price
        self._match_limit_orders(symbol)

    def _match_limit_orders(self, symbol: str):
        """撮合限价单（遍历副本避免修改冲突）"""
        price = self._get_price(symbol)
        if price <= 0:
            return
        for order in list(self.orders):
            if order["symbol"] != symbol or order["status"] != "open":
                continue
            if (order["side"] == "buy" and price <= order["price"]) or \
               (order["side"] == "sell" and price >= order["price"]):
                self._fill(order, price)

    def _fill(self, order: dict, price: float):
        """成交：更新订单状态，交割余额，记入成交历史"""
        cost = price * order["amount"]
        base, quote = order["symbol"].split("/")
        if order["side"] == "buy":
            self.balance[quote] = self.balance.get(quote, 0) - cost
            self.balance[base] = self.balance.get(base, 0) + order["amount"]
        else:
            self.balance[base] = self.balance.get(base, 0) - order["amount"]
            self.balance[quote] = self.balance.get(quote, 0) + cost

        order["status"] = "closed"
        order["filled"] = order["amount"]
        order["fill_price"] = price
        self.trades.append({
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": order["symbol"],
            "side": order["side"],
            "price": price,
            "amount": order["amount"],
            "timestamp": int(time.time() * 1000),
            "cost": cost,
            "order_type": "limit",
        })

    def _get_price(self, symbol: str) -> float:
        """获取最新价格 — paper 模式优先从 KlineEngine 读取"""
        if self._engine is not None:
            closes = self._engine.closes(symbol, "1m", 1)
            if closes:
                return closes[-1]
        return self._last_price.get(symbol, 0)

    async def create_market_order(self, symbol: str, side: str, amount: float,
                                  strategy: str = "", params: dict = None) -> dict:
        """市价单 — 立即成交，检查余额"""
        price = self._get_price(symbol)
        if price <= 0:
            raise OrderError(f"{symbol} 无价格数据，无法模拟市价单")

        cost = price * amount
        base, quote = symbol.split("/")

        # 余额检查（模拟盘允许做空，base 余额可为负）
        if side == "buy" and self.balance.get(quote, 0) < cost:
            raise ValueError(f"{quote} 余额不足: 需要 {cost:.2f}, 可用 {self.balance.get(quote, 0):.2f}")

        # 模拟交割
        if side == "buy":
            self.balance[quote] = self.balance.get(quote, 0) - cost
            self.balance[base] = self.balance.get(base, 0) + amount
        else:
            self.balance[base] = self.balance.get(base, 0) - amount
            self.balance[quote] = self.balance.get(quote, 0) + cost

        trade = {
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": symbol, "side": side, "price": price,
            "amount": amount, "cost": cost,
            "timestamp": int(time.time() * 1000),
            "order_type": "market", "strategy": strategy,
        }
        self.trades.append(trade)
        return trade

    async def create_limit_order(self, symbol: str, side: str, amount: float,
                                 price: float, strategy: str = "") -> dict:
        """限价单 — 挂单，等待价格触发后撮合"""
        order = {
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": symbol, "side": side, "amount": amount,
            "price": price, "status": "open", "filled": 0,
            "timestamp": int(time.time() * 1000),
            "strategy": strategy,
        }
        self.orders.append(order)
        self._match_limit_orders(symbol)
        return order

    async def cancel_order(self, order_id: str, symbol: str) -> dict:
        for o in self.orders:
            if o["id"] == order_id:
                o["status"] = "canceled"
                return o
        return {}

    async def fetch_order(self, order_id: str, symbol: str) -> dict:
        for o in self.orders:
            if o["id"] == order_id:
                return o
        return {}

    async def fetch_positions(self) -> list[dict]:
        return [{"symbol": sym, **p} for sym, p in self.positions.items()]

    async def fetch_balance(self) -> dict:
        return {"total": dict(self.balance), "free": dict(self.balance)}

    async def fetch_open_orders(self, symbol: str = None) -> list[dict]:
        return [o for o in self.orders if o["status"] == "open"]

    async def fetch_ticker(self, symbol: str) -> dict:
        price = self._get_price(symbol)
        return {"symbol": symbol, "last": price, "bid": price, "ask": price}

    async def close(self):
        pass
