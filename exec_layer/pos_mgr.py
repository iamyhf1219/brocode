"""
仓位管理器 — 维护内存仓位状态，处理开平仓后的仓位更新。

特性：
- 启动时从交易所拉取持仓重建状态
- 每次成交后更新仓位（开仓/加仓/减仓/平仓）
- 通过 AppState 广播给 Dashboard
"""

from shared.app_state import AppState, Position


class PositionManager:
    def __init__(self, app_state: AppState):
        self.app_state = app_state

    async def reconcile(self, exchange):
        """
        启动时从交易所拉取实际持仓，重建内存状态。

        这解决了 bot 重启后不知道已有仓位的问题——
        不会因为重启而在 EMA 交叉时重复开仓。
        """
        positions = await exchange.fetch_positions()
        pos_map = {}
        for p in positions:
            size = abs(float(p.get("contracts", 0) or 0))
            if size == 0:
                continue
            pos_map[p["symbol"]] = Position(
                symbol=p["symbol"],
                side="long" if p.get("side", "long") == "long" else "short",
                size=size,
                entry_price=float(p.get("entryPrice", 0) or 0),
            )
        await self.app_state.update_positions(pos_map)

    async def on_trade(self, trade: dict):
        """
        成交后更新仓位。买入加多/减空，卖出加空/减多。

        加仓时重新计算平均入场价。
        """
        symbol = trade["symbol"]
        side = trade["side"]
        amount = trade["amount"]
        price = trade["price"]

        async with self.app_state.lock:
            pos = self.app_state.positions.get(symbol)

            if side == "buy":
                if pos and pos.side == "short":
                    # 平空：减少空头仓位
                    remaining = pos.size - amount
                    if remaining <= 1e-8:
                        del self.app_state.positions[symbol]
                    else:
                        pos.size = remaining
                else:
                    # 开多/加多
                    if pos:
                        # 加权平均入场价
                        new_size = pos.size + amount
                        pos.entry_price = (
                            pos.entry_price * pos.size + price * amount
                        ) / new_size
                        pos.size = new_size
                    else:
                        self.app_state.positions[symbol] = Position(
                            symbol=symbol, side="long", size=amount,
                            entry_price=price)

            else:  # sell
                if pos and pos.side == "long":
                    # 平多：减少多头仓位
                    remaining = pos.size - amount
                    if remaining <= 1e-8:
                        del self.app_state.positions[symbol]
                    else:
                        pos.size = remaining
                else:
                    # 开空/加空
                    if pos:
                        new_size = pos.size + amount
                        pos.entry_price = (
                            pos.entry_price * pos.size + price * amount
                        ) / new_size
                        pos.size = new_size
                    else:
                        self.app_state.positions[symbol] = Position(
                            symbol=symbol, side="short", size=amount,
                            entry_price=price)
