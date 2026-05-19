"""
事件分析策略 — 检测突破/崩盘事件。

优化点：去掉 numpy 依赖，纯 Python 计算。
"""

from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class EventStrategy(BaseStrategy):
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        tf = self.params.get("timeframe", "15m")
        breakout_pct = self.params.get("breakout_pct", 2.0) / 100.0

        if not engine.is_warm(symbol, tf):
            return None

        closes = engine.closes(symbol, tf, 20)
        volumes = engine.volumes(symbol, tf, 20)
        if len(closes) < 20:
            return None

        # 最新 bar 涨跌幅（避免除零）
        if closes[-2] == 0:
            return None
        ret = (closes[-1] - closes[-2]) / closes[-2]

        # 纯 Python 均值
        ref_vols = volumes[:-1]
        avg_vol = sum(ref_vols) / len(ref_vols)
        last_vol = volumes[-1]

        # 放量确认（至少 1.5x），避免孤立的 K 线形态误判
        if last_vol <= avg_vol * 1.5:
            return None

        vol_ratio = last_vol / avg_vol

        if ret > breakout_pct:
            return Signal(
                symbol=symbol, direction="long",
                confidence=min(0.85, abs(ret) * 10 + vol_ratio * 0.1),
                strategy="event",
                reason=f"突破阳线 {ret:.2%} 放量 {vol_ratio:.1f}x",
            )
        elif ret < -breakout_pct:
            return Signal(
                symbol=symbol, direction="short",
                confidence=min(0.85, abs(ret) * 10 + vol_ratio * 0.1),
                strategy="event",
                reason=f"突破阴线 {ret:.2%} 放量 {vol_ratio:.1f}x",
            )
        return None
