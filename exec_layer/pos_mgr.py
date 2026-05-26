"""
仓位管理器 — 维护内存仓位状态，处理开平仓后的仓位更新。

特性：
- 启动时从交易所拉取持仓重建状态
- 每次成交后更新仓位（开仓/加仓/减仓/平仓）
- 通过 AppState 广播给 Dashboard
- 启动时从 SQLite 恢复历史平仓记录
"""

import sqlite3
import time

from shared.app_state import AppState, Position, ClosedPosition


class PositionManager:
    def __init__(self, app_state: AppState, db_path: str = "brocode_trades.db"):
        self.app_state = app_state
        self.db_path = db_path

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
                opened_at=time.time(),
            )
        await self.app_state.update_positions(pos_map)

    async def reconcile_closed_positions(self):
        """从 SQLite 恢复历史平仓记录（重启后 Dashboard 历史不丢失）。"""
        try:
            conn = sqlite3.connect(self.db_path)
            rows = conn.execute("""
                SELECT symbol, side, amount, price, pnl, strategy,
                       entry_reason, opened_at, closed_at
                FROM trades
                WHERE closed_at IS NOT NULL
                ORDER BY closed_at ASC
                LIMIT 500
            """).fetchall()
            conn.close()
        except Exception:
            return

        async with self.app_state.lock:
            for row in rows:
                symbol, side, amount, price, pnl, strategy, \
                    entry_reason, opened_at, closed_at = row
                pnl_pct = 0.0
                self.app_state.closed_positions.append(ClosedPosition(
                    symbol=symbol, side=side, size=amount or 0,
                    entry_price=price or 0, exit_price=0,
                    pnl=pnl or 0, pnl_pct=pnl_pct,
                    opened_at=opened_at or 0, closed_at=closed_at or 0,
                    open_reason=entry_reason or "", strategy=strategy or "",
                ))

    async def on_trade(self, trade: dict):
        symbol = trade["symbol"]
        side = trade["side"]
        amount = trade["amount"]
        price = trade["price"]
        reason = trade.get("reason", "")
        strategy = trade.get("strategy", "")
        params = trade.get("params", {}) or {}
        leverage = float(params.get("leverage", 1.0))
        stop_pct = float(params.get("stop_loss_pct", 0.05))

        async with self.app_state.lock:
            pos = self.app_state.positions.get(symbol)

            if side == "buy":
                if pos and pos.side == "short":
                    # 平空
                    pnl_pct = (1 - price / pos.entry_price) * 100 if pos.entry_price > 0 else 0
                    closed_size = min(amount, pos.size)
                    self.app_state.closed_positions.append(ClosedPosition(
                        symbol=symbol, side=pos.side, size=closed_size,
                        entry_price=pos.entry_price, exit_price=price,
                        pnl=(pos.entry_price - price) * closed_size,
                        pnl_pct=pnl_pct,
                        opened_at=pos.opened_at, closed_at=time.time(),
                        open_reason=pos.open_reason, strategy=pos.strategy,
                    ))
                    remaining = pos.size - amount
                    if remaining <= 1e-8:
                        del self.app_state.positions[symbol]
                    else:
                        pos.margin_locked *= remaining / pos.size
                        pos.size = remaining
                else:
                    # 开多/加多
                    if pos:
                        new_size = pos.size + amount
                        pos.entry_price = (
                            pos.entry_price * pos.size + price * amount
                        ) / new_size
                        pos.size = new_size
                        if leverage > 1:
                            pos.margin_locked += price * amount / leverage
                            pos.stop_loss = pos.entry_price * (1 - stop_pct)
                    else:
                        self.app_state.positions[symbol] = Position(
                            symbol=symbol, side="long", size=amount,
                            entry_price=price,
                            stop_loss=price * (1 - stop_pct),
                            opened_at=time.time(), open_reason=reason,
                            strategy=strategy,
                            trade_id=f"{symbol}_{int(time.time() * 1_000_000)}",
                            leverage=leverage,
                            margin_locked=price * amount / leverage if leverage > 1 else 0.0)

            else:  # sell
                if pos and pos.side == "long":
                    # 平多
                    pnl_pct = (price / pos.entry_price - 1) * 100 if pos.entry_price > 0 else 0
                    closed_size = min(amount, pos.size)
                    self.app_state.closed_positions.append(ClosedPosition(
                        symbol=symbol, side=pos.side, size=closed_size,
                        entry_price=pos.entry_price, exit_price=price,
                        pnl=(price - pos.entry_price) * closed_size,
                        pnl_pct=pnl_pct,
                        opened_at=pos.opened_at, closed_at=time.time(),
                        open_reason=pos.open_reason, strategy=pos.strategy,
                    ))
                    remaining = pos.size - amount
                    if remaining <= 1e-8:
                        del self.app_state.positions[symbol]
                    else:
                        pos.margin_locked *= remaining / pos.size
                        pos.size = remaining
                else:
                    # 开空/加空
                    if pos:
                        new_size = pos.size + amount
                        pos.entry_price = (
                            pos.entry_price * pos.size + price * amount
                        ) / new_size
                        pos.size = new_size
                        if leverage > 1:
                            pos.margin_locked += price * amount / leverage
                            pos.stop_loss = pos.entry_price * (1 + stop_pct)
                    else:
                        self.app_state.positions[symbol] = Position(
                            symbol=symbol, side="short", size=amount,
                            entry_price=price,
                            stop_loss=price * (1 + stop_pct),
                            opened_at=time.time(), open_reason=reason,
                            strategy=strategy,
                            trade_id=f"{symbol}_{int(time.time() * 1_000_000)}",
                            leverage=leverage,
                            margin_locked=price * amount / leverage if leverage > 1 else 0.0)
