"""
参数优化器 — 根据交易结果自适应调整策略参数。

规则（每 N 笔触发）：
- A级（大赚 >5%）：对应策略参数向敏感方向调整
- F级（大亏 >5%）：对应策略参数向保守方向调整
- 边界钳制，防止参数漂移出合理范围
"""

import logging

logger = logging.getLogger(__name__)

# 参数边界 (min, max)
PARAM_BOUNDS = {
    "ema_cross": {
        "fast_period": (5, 20),
        "slow_period": (15, 50),
    },
    "heat": {
        "vol_multiplier": (1.5, 4.0),
    },
    "event": {
        "breakout_pct": (1.0, 5.0),
    },
}

# (A_step, F_step) — A级调整 / F级调整
# A级=策略盈利→更敏感, F级=策略亏损→更保守
PARAM_STEPS = {
    "ema_cross": {
        "fast_period": (-1, +1),
        "slow_period": (+1, -1),
    },
    "heat": {
        "vol_multiplier": (-0.2, +0.2),
    },
    "event": {
        "breakout_pct": (-0.2, +0.2),
    },
}

A_THRESHOLD = 0.05    # >5% → A级
F_THRESHOLD = -0.05   # < -5% → F级


class ParameterOptimizer:
    def __init__(self, strategies, app_state, config=None):
        self.strategies = {s.name: s for s in strategies}
        self.app_state = app_state
        self.enabled = getattr(config, "enabled", True) if config else True
        self.review_interval = getattr(config, "review_interval", 10) if config else 10
        self._trade_count = 0
        self._pending: list[tuple[str, float, float]] = []

    def record_trade(self, strategy: str, pnl: float, pnl_pct: float):
        if not self.enabled:
            return
        self._pending.append((strategy, pnl, pnl_pct))
        self._trade_count += 1

        if self._trade_count % self.review_interval == 0:
            self._optimize()
            self._pending.clear()

    def _optimize(self):
        for strategy_name, _pnl, pnl_pct in self._pending:
            if strategy_name not in self.strategies:
                continue
            if strategy_name not in PARAM_BOUNDS:
                continue

            bounds = PARAM_BOUNDS[strategy_name]
            steps = PARAM_STEPS[strategy_name]
            st = self.strategies[strategy_name]

            if pnl_pct > A_THRESHOLD:
                self._apply_steps(st, bounds, steps, grade=0)
            elif pnl_pct < F_THRESHOLD:
                self._apply_steps(st, bounds, steps, grade=1)

    def _apply_steps(self, st, bounds, steps, grade):
        new_params = {}
        for param_name, (lo, hi) in bounds.items():
            if param_name not in steps:
                continue
            step = steps[param_name][grade]
            current = st.params.get(param_name)
            if current is None:
                continue
            new_val = type(current)(max(lo, min(hi, current + step)))
            if new_val != current:
                new_params[param_name] = new_val

        if new_params:
            st.update_params(new_params)
            label = "A级" if grade == 0 else "F级"
            logger.info("%s 参数优化 %s: %s", label, st.name, new_params)
