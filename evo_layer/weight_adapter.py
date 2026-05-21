"""
自适应权重调整器 — 每 N 笔交易后根据各策略 PnL 表现调整融合权重。

规则：
- 近期平均盈利 → 权重 +step
- 近期平均亏损 → 权重 -step
- 范围 [0.05, 0.50]
- 非零权重归一化
"""


class WeightAdapter:
    def __init__(self, initial_weights: dict,
                 step: float = 0.05, min_w: float = 0.05, max_w: float = 0.50):
        self.weights = dict(initial_weights)
        self.step = step
        self.min_w = min_w
        self.max_w = max_w

    def adapt(self, tracker) -> dict:
        """根据 SignalQualityTracker 的 PnL 记录调整权重，返回新权重 dict"""
        new_weights = dict(self.weights)

        for strategy in tracker.all_strategies():
            if strategy not in new_weights:
                continue
            avg = tracker.avg_pnl(strategy)
            if avg is None:
                continue
            if avg > 0:
                new_weights[strategy] = min(self.max_w,
                                            new_weights[strategy] + self.step)
            else:
                new_weights[strategy] = max(self.min_w,
                                            new_weights[strategy] - self.step)

        # 归一化非零权重
        active = sum(w for w in new_weights.values() if w > 0)
        if active > 0:
            for k in new_weights:
                if new_weights[k] > 0:
                    new_weights[k] = round(new_weights[k] / active, 4)

        return new_weights
