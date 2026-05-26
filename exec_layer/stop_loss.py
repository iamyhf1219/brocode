"""
止损管理器 — ATR 动态止损 + 跟踪止损。

支持三种止损模式（优先级递减）：
1. 显式 stop_loss（由策略设定）
2. ATR 动态止损（从 KlineEngine 读取）
3. 固定百分比止损（回退）

跟踪止损：价格有利时自动上移（做多）/下移（做空）止损线。
"""

import asyncio
import time
import logging
from shared.app_state import AppState, ClosedPosition

logger = logging.getLogger(__name__)


class StopLossManager:
    def __init__(self, app_state: AppState, exchange,
                 default_pct: float = 0.02,
                 exit_config=None, kline_engine=None):
        self.app_state = app_state
        self.exchange = exchange
        self.default_pct = default_pct
        self.exit_config = exit_config
        self.kline_engine = kline_engine
        # 跟踪止损记录: symbol → 最高/最低价
        self._trailing: dict[str, float] = {}

    async def run(self):
        """后台协程：每 5 秒检查所有持仓的止损条件"""
        while True:
            await asyncio.sleep(5)
            async with self.app_state.lock:
                for symbol, pos in list(self.app_state.positions.items()):
                    try:
                        current = await self._get_current_price(symbol)
                    except Exception:
                        continue
                    if current <= 0:
                        continue

                    stop_price = self._resolve_stop(symbol, pos, current)
                    if stop_price is None:
                        continue

                    triggered = (
                        (pos.side == "long" and current <= stop_price) or
                        (pos.side == "short" and current >= stop_price)
                    )
                    if triggered:
                        await self._execute_stop(symbol, pos, stop_price)
                        self._trailing.pop(symbol, None)

    async def _get_current_price(self, symbol: str) -> float:
        """获取当前价格：KlineEngine 优先，断开时回退 REST API"""
        if self.kline_engine is not None:
            closes = self.kline_engine.closes(symbol, "1m", 1)
            if closes:
                return closes[-1]
        try:
            ticker = await self.exchange.fetch_ticker(symbol)
            price = ticker.get("last", 0) or 0
            if price > 0:
                return price
        except Exception:
            pass
        return 0.0

    def _resolve_stop(self, symbol: str, pos, current: float) -> float | None:
        """确定止损价：显式 > ATR 动态 > 固定百分比"""
        # 1. 显式止损
        if pos.stop_loss is not None:
            stop = pos.stop_loss
            # 跟踪止损
            stop = self._apply_trailing(symbol, pos, current, stop)
            return stop

        # 2. ATR 动态止损
        if (self.exit_config is not None
                and self.exit_config.atr_stop_enabled
                and self.kline_engine is not None):
            atr = self.kline_engine.atr(
                symbol, "15m", 14)
            if atr > 0:
                multiplier = getattr(
                    self.exit_config, "stop_atr_multiplier", 1.5)
                if pos.side == "long":
                    stop = pos.entry_price - atr * multiplier
                else:
                    stop = pos.entry_price + atr * multiplier
                stop = self._apply_trailing(symbol, pos, current, stop)
                return stop

        # 3. 固定百分比回退
        if pos.side == "long":
            base_stop = pos.entry_price * (1 - self.default_pct)
        else:
            base_stop = pos.entry_price * (1 + self.default_pct)
        return self._apply_trailing(symbol, pos, current, base_stop)

    def _apply_trailing(self, symbol: str, pos, current: float,
                        base_stop: float) -> float:
        """跟踪止损：价格有利时移动止损线"""
        trailing_pct = 0.03
        if self.exit_config is not None:
            trailing_pct = self.exit_config.trailing_stop_pct

        if pos.side == "long":
            peak = self._trailing.get(symbol, current)
            if current > peak:
                peak = current
                self._trailing[symbol] = peak
            trailing_stop = peak * (1 - trailing_pct)
            return max(base_stop, trailing_stop)
        else:
            trough = self._trailing.get(symbol, current)
            if current < trough:
                trough = current
                self._trailing[symbol] = trough
            trailing_stop = trough * (1 + trailing_pct)
            return min(base_stop, trailing_stop)

    async def _execute_stop(self, symbol: str, pos, stop_price: float):
        """执行止损：市价平仓，传递杠杆参数以正确释放保证金"""
        side = "sell" if pos.side == "long" else "buy"
        lev = getattr(pos, 'leverage', 1.0) or 1.0
        mg = getattr(pos, 'margin_locked', 0.0) or 0.0
        try:
            trade = await self.exchange.create_market_order(
                symbol, side, pos.size, "stop_loss",
                params={"leverage": lev, "margin_locked": mg})
            fill_price = trade.get("price", stop_price)
            if pos.side == "long":
                pnl = (fill_price - pos.entry_price) * pos.size
                pnl_pct = (fill_price / pos.entry_price - 1) * 100
            else:
                pnl = (pos.entry_price - fill_price) * pos.size
                pnl_pct = (1 - fill_price / pos.entry_price) * 100
            self.app_state.closed_positions.append(ClosedPosition(
                symbol=symbol, side=pos.side, size=pos.size,
                entry_price=pos.entry_price, exit_price=fill_price,
                pnl=pnl, pnl_pct=pnl_pct,
                opened_at=pos.opened_at, closed_at=time.time(),
                open_reason=pos.open_reason, strategy=pos.strategy,
            ))
            del self.app_state.positions[symbol]
            logger.info(f"止损触发 {symbol} {pos.side} @ {stop_price:.2f}")
        except Exception as e:
            logger.error(f"止损执行失败 {symbol} {pos.side}: {e}")
