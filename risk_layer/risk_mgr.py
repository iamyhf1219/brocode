"""
风险管理器 — 信号三级校验：日亏损上限 / 总敞口上限 / 单币仓位上限。

风控拒绝后抛出 RiskBlockError，阻止订单进入执行层。
"""

from shared.exceptions import RiskBlockError


class RiskManager:
    def __init__(self, config, app_state):
        self.config = config.risk
        self.app_state = app_state

    @property
    def initial_balance(self) -> float:
        return self.app_state.initial_balance

    @property
    def daily_pnl(self) -> float:
        """从 PortfolioTracker 获取当日已实现盈亏"""
        p = self.app_state.latest_portfolio
        if p is not None:
            return p.daily_pnl
        return 0.0

    async def check_signal(self, signal: dict) -> bool:
        """
        三级风控校验。通过返回 True，拒绝抛出 RiskBlockError。

        校验顺序：日亏损 → 总敞口 → 单币仓位
        """
        symbol = signal["symbol"]
        direction = signal["direction"]

        # 平仓/退出指令不经过风控（止损/止盈/手动平仓必须执行）
        if direction in ("close", "exit_long", "exit_short"):
            return True

        balance = self.initial_balance

        # --- 一级：日亏损上限 ---
        if balance > 0:
            daily_loss_pct = -self.daily_pnl / balance
            if daily_loss_pct > self.config.max_daily_loss:
                raise RiskBlockError(f"日亏损超限: {daily_loss_pct:.2%}")

        # --- 二级：总敞口上限（杠杆用保证金，现货用名义价值）---
        total_exposure = 0.0
        for p in self.app_state.positions.values():
            lev = getattr(p, 'leverage', 1.0) or 1.0
            if lev > 1.0:
                total_exposure += getattr(p, 'margin_locked', 0.0) or 0.0
            else:
                total_exposure += abs(p.size * p.entry_price)
        if balance > 0:
            exposure_pct = total_exposure / balance
            if exposure_pct > self.config.max_total_exposure:
                raise RiskBlockError(f"总敞口超限: {exposure_pct:.2%}")

        # --- 三级：单币仓位上限 ---
        pos = self.app_state.positions.get(symbol)
        if pos and balance > 0:
            lev = getattr(pos, 'leverage', 1.0) or 1.0
            if lev > 1.0:
                pos_size = (getattr(pos, 'margin_locked', 0.0) or 0.0) / balance
            else:
                pos_size = abs(pos.size * pos.entry_price) / balance
            if pos_size >= self.config.max_position_size and direction == pos.side:
                raise RiskBlockError(f"{symbol} 仓位超限: {pos_size:.2%}")

        return True
