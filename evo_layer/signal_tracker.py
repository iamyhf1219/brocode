"""
信号质量追踪器 — 按信号源记录每笔平仓 PnL，供自适应权重调整使用。
"""

from collections import defaultdict


class SignalQualityTracker:
    def __init__(self, max_records: int = 50):
        self.max_records = max_records
        # strategy → list of PnL values
        self._pnl_history: dict[str, list[float]] = defaultdict(list)

    def record(self, strategy: str, pnl: float):
        """记录一笔平仓的 PnL（由 evo_layer 在收到 ClosedPosition 时调用）"""
        self._pnl_history[strategy].append(pnl)
        if len(self._pnl_history[strategy]) > self.max_records:
            self._pnl_history[strategy] = self._pnl_history[strategy][-self.max_records:]

    def avg_pnl(self, strategy: str, window: int = 10) -> float | None:
        """获取某策略的近期平均 PnL"""
        pnls = self._pnl_history.get(strategy, [])
        if not pnls:
            return None
        recent = pnls[-window:]
        return sum(recent) / len(recent)

    def all_strategies(self) -> list[str]:
        """返回所有被记录过的策略名"""
        return list(self._pnl_history.keys())
