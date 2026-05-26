"""
模拟交易所 — 本地虚拟撮合，支持现货和杠杆模式。

杠杆模式：
- buy: 只冻结保证金 (cost / leverage)，不交割 base 资产
- sell: 释放保证金 + 结算 PnL
- fetch_balance: total = free + 保证金 + 未实现盈亏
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
        # 杠杆仓位追踪: symbol → {side, amount, entry_price, leverage, margin}
        self._leveraged: dict[str, dict] = {}

    def set_price(self, symbol: str, price: float):
        self._last_price[symbol] = price
        self._match_limit_orders(symbol)

    def _match_limit_orders(self, symbol: str):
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
        cost = price * order["amount"]
        params = order.get("params", {}) or {}
        leverage = float(params.get("leverage", 1))

        if leverage > 1:
            self._settle_leveraged(order, price, cost, leverage, params)
        else:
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
            "params": params,
        })

    def _settle_leveraged(self, order: dict, price: float, cost: float,
                          leverage: float, params: dict = None):
        """杠杆交割 — 支持多空。buy=开多/平空, sell=开空/平多"""
        symbol = order["symbol"]
        side = order["side"]
        params = params or {}
        existing = self._leveraged.get(symbol)

        # 平仓: buy 平空, sell 平多
        if existing and (
            (side == "buy" and existing["side"] == "short") or
            (side == "sell" and existing["side"] == "long")
        ):
            margin = existing["margin"]
            amt = min(order["amount"], existing["amount"])
            if existing["side"] == "long":
                pnl = (price - existing["entry_price"]) * amt
            else:
                pnl = (existing["entry_price"] - price) * amt
            self.balance["USDT"] += margin + pnl
            del self._leveraged[symbol]
            return

        # 开仓: buy 开多, sell 开空
        margin = cost / leverage
        if self.balance.get("USDT", 0) < margin:
            raise ValueError(f"保证金不足: 需要 {margin:.2f}, 可用 {self.balance.get('USDT', 0):.2f}")
        self.balance["USDT"] -= margin
        self._leveraged[symbol] = {
            "side": "long" if side == "buy" else "short",
            "amount": order["amount"],
            "entry_price": price,
            "leverage": leverage,
            "margin": margin,
        }

    def _get_price(self, symbol: str) -> float:
        if self._engine is not None:
            closes = self._engine.closes(symbol, "1m", 1)
            if closes:
                return closes[-1]
        return self._last_price.get(symbol, 0)

    async def create_market_order(self, symbol: str, side: str, amount: float,
                                  strategy: str = "", params: dict = None) -> dict:
        price = self._get_price(symbol)
        if price <= 0:
            raise OrderError(f"{symbol} 无价格数据，无法模拟市价单")

        cost = price * amount
        params = params or {}
        leverage = float(params.get("leverage", 1))

        if leverage > 1:
            self._settle_leveraged(
                {"symbol": symbol, "side": side, "amount": amount},
                price, cost, leverage, params)
        else:
            base, quote = symbol.split("/")
            if side == "buy":
                if self.balance.get(quote, 0) < cost:
                    raise ValueError(f"{quote} 余额不足: 需要 {cost:.2f}, 可用 {self.balance.get(quote, 0):.2f}")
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
            "params": params,
        }
        self.trades.append(trade)
        return trade

    async def create_limit_order(self, symbol: str, side: str, amount: float,
                                 price: float, strategy: str = "",
                                 params: dict = None) -> dict:
        order = {
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": symbol, "side": side, "amount": amount,
            "price": price, "status": "open", "filled": 0,
            "timestamp": int(time.time() * 1000),
            "strategy": strategy,
            "params": params or {},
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
        free = dict(self.balance)
        total = dict(self.balance)
        # 杠杆仓位: total = free + 保证金 + 未实现盈亏
        for sym, pos in list(self._leveraged.items()):
            total["USDT"] = total.get("USDT", 0) + pos["margin"]
            price = self._get_price(sym)
            if price > 0:
                if pos["side"] == "long":
                    total["USDT"] += (price - pos["entry_price"]) * pos["amount"]
                elif pos["side"] == "short":
                    total["USDT"] += (pos["entry_price"] - price) * pos["amount"]
        return {"total": total, "free": free}

    async def fetch_open_orders(self, symbol: str = None) -> list[dict]:
        return [o for o in self.orders if o["status"] == "open"]

    async def fetch_ticker(self, symbol: str) -> dict:
        price = self._get_price(symbol)
        return {"symbol": symbol, "last": price, "bid": price, "ask": price}

    async def close(self):
        pass
