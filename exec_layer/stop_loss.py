"""
止损管理器 — 后台协程定时巡检持仓，触发止损后立即市价平仓。

优化点：default_pct 从 config 读取而非硬编码。
"""

import asyncio
import logging
from shared.app_state import AppState

logger = logging.getLogger(__name__)


class StopLossManager:
    def __init__(self, app_state: AppState, exchange,
                 default_pct: float = 0.02):
        self.app_state = app_state
        self.exchange = exchange
        self.default_pct = default_pct

    async def run(self):
        """后台协程：每 5 秒检查所有持仓的止损条件"""
        while True:
            await asyncio.sleep(5)
            async with self.app_state.lock:
                # 使用 list() 复制避免迭代时修改
                for symbol, pos in list(self.app_state.positions.items()):
                    try:
                        ticker = await self.exchange.fetch_ticker(symbol)
                        current = ticker.get("last", 0)
                    except Exception:
                        continue
                    if current <= 0:
                        continue

                    # 确定止损价：显式设置 > config 默认百分比
                    stop_price = pos.stop_loss
                    if stop_price is None:
                        if pos.side == "long":
                            stop_price = pos.entry_price * (1 - self.default_pct)
                        else:
                            stop_price = pos.entry_price * (1 + self.default_pct)

                    # 触发检查
                    triggered = (
                        (pos.side == "long" and current <= stop_price) or
                        (pos.side == "short" and current >= stop_price)
                    )
                    if triggered:
                        await self._execute_stop(symbol, pos, stop_price)

    async def _execute_stop(self, symbol: str, pos, stop_price: float):
        """执行止损：市价平仓"""
        side = "sell" if pos.side == "long" else "buy"
        try:
            await self.exchange.create_market_order(
                symbol, side, pos.size, "stop_loss")
            del self.app_state.positions[symbol]
            logger.info(f"止损触发 {symbol} {pos.side} @ {stop_price:.2f}")
        except Exception:
            pass
