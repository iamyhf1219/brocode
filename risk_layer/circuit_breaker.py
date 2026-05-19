"""
熔断器 — 检测净值快速回撤，触发后禁止新开仓 5 分钟。

触发条件：30 分钟内净值回撤超过 threshold_pct（默认 2%）
恢复条件：cool down 5 分钟后自动复位
"""

import time
from shared.exceptions import CircuitBreakerError


class CircuitBreaker:
    def __init__(self, threshold_pct: float = 0.02):
        self.threshold_pct = threshold_pct
        self._tripped = False
        self._trip_time: float = 0
        self._cooldown_sec = 300  # 5 分钟冷却
        # (timestamp, balance) 快照，保留最近 30 分钟
        self._balance_snapshots: list[tuple[float, float]] = []

    def update_balance(self, balance: float):
        """更新净值快照并检查是否需要熔断"""
        now = time.time()
        self._balance_snapshots.append((now, balance))
        # 清理 30 分钟前的旧快照
        cutoff = now - 1800
        self._balance_snapshots = [
            (t, b) for t, b in self._balance_snapshots if t > cutoff
        ]
        self._check()

    def _check(self):
        """检查最近 30 分钟回撤是否超阈值"""
        if len(self._balance_snapshots) < 2:
            return
        # 如果已熔断且未满冷却期，不重复触发
        if self._tripped and time.time() - self._trip_time < self._cooldown_sec:
            return
        oldest = self._balance_snapshots[0][1]
        newest = self._balance_snapshots[-1][1]
        if oldest > 0:
            drawdown = (oldest - newest) / oldest
            if drawdown > self.threshold_pct:
                self._tripped = True
                self._trip_time = time.time()

    def is_open(self) -> bool:
        """熔断器是否打开（禁止交易）"""
        if not self._tripped:
            return False
        # 冷却期满，自动复位
        if time.time() - self._trip_time > self._cooldown_sec:
            self._tripped = False
            return False
        return True

    def check(self):
        """检查熔断状态，若打开直接抛异常"""
        if self.is_open():
            raise CircuitBreakerError("熔断中，禁止新开仓")
