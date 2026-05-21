"""
EMA 趋势跟随策略 — 经典的双均线金叉/死叉信号。

参数：
- fast_period: 快线周期（默认 9）
- slow_period: 慢线周期（默认 21）
- timeframe: 使用的时间周期（默认 15m）

信号逻辑：
- 金叉（快线从下穿上穿慢线）→ long
- 死叉（快线从上穿下穿慢线）→ short
"""

from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class EMATrendStrategy(BaseStrategy):
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        fast = self.params.get("fast_period", 9)
        slow = self.params.get("slow_period", 21)
        tf = self.params.get("timeframe", "15m")

        # 预热未完成 → 不产生信号
        if not engine.is_warm(symbol, tf):
            return None

        # 取足够长的收盘价序列计算两个 EMA
        closes = engine.closes(symbol, tf, slow * 3)
        if len(closes) < slow + 1:
            return None

        ema_fast = engine.ema(closes, fast)
        ema_slow = engine.ema(closes, slow)

        # 取最后两根 bar 的 EMA 值，判断交叉
        prev_fast, curr_fast = ema_fast[-2], ema_fast[-1]
        prev_slow, curr_slow = ema_slow[-2], ema_slow[-1]

        # 金叉：快线从下方穿透慢线
        if prev_fast <= prev_slow and curr_fast > curr_slow:
            return Signal(
                symbol=symbol, direction="long",
                confidence=0.7, strategy="ema_cross",
                reason=f"金叉 {fast}/{slow} {tf}",
            )
        # 死叉：快线从上方穿透慢线
        elif prev_fast >= prev_slow and curr_fast < curr_slow:
            return Signal(
                symbol=symbol, direction="short",
                confidence=0.7, strategy="ema_cross",
                reason=f"死叉 {fast}/{slow} {tf}",
            )
        return None

    async def evaluate_exit(self, symbol: str, engine: KlineEngine,
                            position) -> Signal | None:
        """趋势衰竭退出：持仓方向与交叉方向相反时触发"""
        if position is None:
            return None
        fast = self.params.get("fast_period", 9)
        slow = self.params.get("slow_period", 21)
        tf = self.params.get("timeframe", "15m")

        if not engine.is_warm(symbol, tf):
            return None
        closes = engine.closes(symbol, tf, slow * 3)
        if len(closes) < slow + 1:
            return None

        ema_fast = engine.ema(closes, fast)
        ema_slow = engine.ema(closes, slow)
        prev_fast, curr_fast = ema_fast[-2], ema_fast[-1]
        prev_slow, curr_slow = ema_slow[-2], ema_slow[-1]

        if position.side == "long" and prev_fast >= prev_slow and curr_fast < curr_slow:
            return Signal(
                symbol=symbol, direction="exit_long",
                confidence=0.6, strategy="ema_cross",
                reason=f"趋势衰竭 死叉 {fast}/{slow} {tf}",
            )
        if position.side == "short" and prev_fast <= prev_slow and curr_fast > curr_slow:
            return Signal(
                symbol=symbol, direction="exit_short",
                confidence=0.6, strategy="ema_cross",
                reason=f"趋势衰竭 金叉 {fast}/{slow} {tf}",
            )
        return None
