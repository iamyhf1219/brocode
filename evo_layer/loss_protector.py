"""
连续亏损保护器 — 检测连续亏损，自动收缩风险敞口。

规则：
- 连续亏损 ≥ max_consecutive_losses → risk_per_trade × decay
- 盈利后逐步恢复 → risk_per_trade × recovery（不超过初始值）
- 风险范围 [0.05, initial_risk]
"""


class LossProtector:
    def __init__(self, initial_risk: float = 0.15,
                 max_consecutive: int = 3,
                 decay: float = 0.8, recovery: float = 1.05):
        self.initial_risk = initial_risk
        self.current_risk = initial_risk
        self.max_consecutive = max_consecutive
        self.decay = decay
        self.recovery = recovery
        self.consecutive_losses = 0
        self.total_trades = 0
        self.total_losses = 0

    @property
    def is_defensive(self) -> bool:
        """是否处于防御模式"""
        return self.current_risk < self.initial_risk

    def on_trade(self, pnl: float):
        """每次平仓后调用"""
        self.total_trades += 1
        if pnl < 0:
            self.consecutive_losses += 1
            self.total_losses += 1
            if self.consecutive_losses >= self.max_consecutive:
                old = self.current_risk
                self.current_risk = max(0.05, self.current_risk * self.decay)
                if self.current_risk < old:
                    from logging import getLogger
                    getLogger(__name__).warning(
                        "连续亏损保护触发: %d连亏, risk %.2f→%.2f",
                        self.consecutive_losses, old, self.current_risk,
                    )
        else:
            self.consecutive_losses = 0
            # 盈利后逐步恢复风险
            if self.current_risk < self.initial_risk:
                self.current_risk = min(
                    self.initial_risk,
                    self.current_risk * self.recovery,
                )
