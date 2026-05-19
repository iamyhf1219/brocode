"""
热度分析策略 — 成交量异动检测。

优化点：去掉 numpy 依赖，纯 Python 计算均值和成交量比较。
"""

from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class HeatStrategy(BaseStrategy):
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        tf = self.params.get("timeframe", "5m")
        vol_mult = self.params.get("vol_multiplier", 2.0)

        if not engine.is_warm(symbol, tf):
            return None

        volumes = engine.volumes(symbol, tf, 50)
        if len(volumes) < 20:
            return None

        # 纯 Python 均值和比较
        ref_vols = volumes[-20:-1]  # 不含当前 bar
        avg_vol = sum(ref_vols) / len(ref_vols)
        last_vol = volumes[-1]

        if last_vol <= avg_vol * vol_mult:
            return None

        closes = engine.closes(symbol, tf, 2)
        last_close, prev_close = closes[-1], closes[-2]
        direction = "long" if last_close > prev_close else "short"
        ratio = last_vol / avg_vol

        return Signal(
            symbol=symbol,
            direction=direction,
            confidence=min(0.8, ratio / vol_mult * 0.4),
            strategy="heat",
            reason=f"放量 {ratio:.1f}x",
        )
