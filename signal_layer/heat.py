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

        # 绝对成交量地板：过滤 testnet 低流动性噪音（从 0→1 不是真放量）
        min_vol = self.params.get("min_volume", 100)
        if avg_vol < min_vol:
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

    async def evaluate_exit(self, symbol: str, engine: KlineEngine,
                            position) -> Signal | None:
        """热度反转退出：量价方向逆转或热度消退"""
        if position is None:
            return None
        tf = self.params.get("timeframe", "5m")

        if not engine.is_warm(symbol, tf):
            return None

        volumes = engine.volumes(symbol, tf, 50)
        closes = engine.closes(symbol, tf, 2)
        if len(volumes) < 20 or len(closes) < 2:
            return None

        ref_vols = volumes[-20:-1]
        avg_vol = sum(ref_vols) / len(ref_vols)
        last_vol = volumes[-1]
        last_close, prev_close = closes[-1], closes[-2]
        current_dir = "long" if last_close > prev_close else "short"

        # 方向逆转：持仓方向与量价方向相反
        if (position.side == "long" and current_dir == "short") or \
           (position.side == "short" and current_dir == "long"):
            return Signal(
                symbol=symbol,
                direction=f"exit_{position.side}",
                confidence=0.5, strategy="heat",
                reason=f"热度反转 量价转{'多' if current_dir == 'long' else '空'}",
            )

        # 热度消退：量缩回均值以下
        if last_vol < avg_vol:
            return Signal(
                symbol=symbol,
                direction=f"exit_{position.side}",
                confidence=0.45, strategy="heat",
                reason="热度消退 量缩回均量以下",
            )
        return None
