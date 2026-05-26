import asyncio
import time
import logging
from datetime import datetime, timezone

from shared.app_state import AppState, PortfolioSnapshot

logger = logging.getLogger(__name__)


class PortfolioTracker:
    def __init__(self, app_state: AppState, exchange, kline_engine=None):
        self.app_state = app_state
        self.exchange = exchange
        self._engine = kline_engine
        self._day_start_equity: float | None = None
        self._current_day: int | None = None
        self._last_history_write: float = 0.0
        self._history_interval: float = 60.0

    def _get_price(self, symbol: str) -> float:
        if self._engine is not None:
            closes = self._engine.closes(symbol, "1m", 1)
            if closes:
                return closes[-1]
        return 0.0

    def _parse_balance(self, balance) -> float:
        if not balance:
            return 0.0
        usdt = balance.get("USDT")
        if isinstance(usdt, dict):
            return float(usdt.get("total", usdt.get("free", 0)) or 0)
        if isinstance(usdt, (int, float)) and usdt > 0:
            return float(usdt)
        total = balance.get("total", {})
        if isinstance(total, dict):
            return float(total.get("USDT", 0) or 0)
        return 0.0

    def _compute_snapshot(self, positions: list, available_usdt: float) -> PortfolioSnapshot:
        position_value = 0.0
        unrealized_pnl = 0.0
        margin_locked = 0.0
        for sym, pos in positions:
            price = self._get_price(sym)
            if price > 0:
                notional = pos.size * price
                if pos.side == "long":
                    position_value += notional
                    unrealized_pnl += pos.size * (price - pos.entry_price)
                else:
                    position_value -= notional
                    unrealized_pnl += pos.size * (pos.entry_price - price)
                lev = getattr(pos, 'leverage', 1.0) or 1.0
                if lev > 1.0:
                    margin_locked += getattr(pos, 'margin_locked', 0.0) or 0.0
                else:
                    margin_locked += notional

        # 杠杆模式: equity = free_USDT + 保证金 + 未实现盈亏
        # 现货模式: equity = free_USDT + position_value (保持不变)
        if margin_locked > 0:
            total_equity = available_usdt + margin_locked + unrealized_pnl
        else:
            total_equity = available_usdt + position_value

        today = datetime.now(timezone.utc).day
        if self._current_day != today or self._day_start_equity is None:
            self._day_start_equity = total_equity
            self._current_day = today

        daily_pnl = total_equity - self._day_start_equity
        daily_pnl_pct = (daily_pnl / self._day_start_equity * 100) if self._day_start_equity > 0 else 0.0

        return PortfolioSnapshot(
            timestamp=time.time(),
            total_equity=total_equity,
            available_usdt=available_usdt,
            position_value=position_value,
            unrealized_pnl=unrealized_pnl,
            daily_pnl=daily_pnl,
            daily_pnl_pct=daily_pnl_pct,
        )

    async def run(self):
        while True:
            await asyncio.sleep(15)
            try:
                async with self.app_state.lock:
                    positions = list(self.app_state.positions.items())
                balance = await self.exchange.fetch_balance()
                available_usdt = self._parse_balance(balance)
                snapshot = self._compute_snapshot(positions, available_usdt)
                async with self.app_state.lock:
                    self.app_state.latest_portfolio = snapshot
                    now = time.time()
                    if now - self._last_history_write >= self._history_interval:
                        self.app_state.portfolio_history.append(snapshot)
                        self._last_history_write = now
            except Exception:
                pass
