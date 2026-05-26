"""
企稳拐点策略 — 检测更高低点（企稳拐点）形态。

核心逻辑：
1. 找到最近两个 swing lows
2. 第二个 low > 第一个 low（更高低点 = 企稳）
3. 第二个 low 附近缩量（说明卖压衰竭）
4. 前期存在上升趋势
5. 上方有足够盈利空间

纯 K 线 + 成交量，不用任何指标。
"""

from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class InflectionStrategy(BaseStrategy):
    def describe(self) -> dict | None:
        return {
            "name": "浪浪·企稳拐点入场",
            "category": "entry",
            "condition": "更高低点(HL)形态 + 缩量企稳 + 前期趋势向上 + 上方盈利空间≥2%",
            "action": "检测到拐点企稳时产生 long 信号，置信度 0.55-0.80",
            "confidence_modifier": 0.08,
            "source": "knowledge",
            "source_detail": "bit浪浪",
        }

    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        tf = self.params.get("timeframe", "15m")
        window = self.params.get("swing_window", 3)
        min_upside = self.params.get("min_upside_pct", 0.02)

        if not engine.is_warm(symbol, tf):
            return None

        closes = engine.closes(symbol, tf, 60)
        highs = engine.highs(symbol, tf, 60)
        lows = engine.lows(symbol, tf, 60)
        volumes = engine.volumes(symbol, tf, 60)
        if len(closes) < 40:
            return None

        swing_lows = _find_swing_lows(lows, window)
        if len(swing_lows) < 2:
            return None

        # 更高低点：最后一个 low > 前一个 low
        last_low = swing_lows[-1]
        prev_low = swing_lows[-2]
        if last_low[1] <= prev_low[1]:
            return None

        # 缩量企稳：第二个 low 附近成交量 < 第一个 low 80%
        vol_last = _volume_around(volumes, last_low[0], 3)
        vol_prev = _volume_around(volumes, prev_low[0], 3)
        if vol_last > vol_prev * 0.8:
            return None

        # 前期存在上升趋势：第1个 low 前 20 bar 的价格在上升
        start = max(0, prev_low[0] - 20)
        prior_closes = closes[start:prev_low[0] + 1]
        if len(prior_closes) < 10:
            return None
        if prior_closes[-1] <= prior_closes[0]:
            return None

        # 上方盈利空间：距 20-bar 高点 ≥ min_upside
        high_20 = max(highs[-20:])
        current = closes[-1]
        if current <= 0:
            return None
        upside = (high_20 - current) / current
        if upside < min_upside:
            return None

        confidence = 0.55 + min(0.25, upside * 5)
        if vol_last < vol_prev * 0.6:
            confidence = min(0.80, confidence + 0.05)

        return Signal(
            symbol=symbol, direction="long",
            confidence=min(0.80, confidence), strategy="inflection",
            reason=f"企稳拐点 HL={last_low[1]:.4f}>{prev_low[1]:.4f} 空间{upside:.1%}",
        )

    async def evaluate_exit(self, symbol: str, engine: KlineEngine,
                            position) -> Signal | None:
        if position is None or position.side != "long":
            return None
        tf = self.params.get("timeframe", "15m")
        window = self.params.get("swing_window", 3)

        if not engine.is_warm(symbol, tf):
            return None

        closes = engine.closes(symbol, tf, 2)
        lows = engine.lows(symbol, tf, 60)
        if len(lows) < 30 or len(closes) < 2:
            return None

        swing_lows = _find_swing_lows(lows, window)
        if not swing_lows:
            return None

        # 跌破最后一个拐点低点 → 退出
        inflection_low = swing_lows[-1][1]
        if closes[-1] < inflection_low:
            return Signal(
                symbol=symbol, direction="exit_long",
                confidence=0.55, strategy="inflection",
                reason=f"跌破拐点 {inflection_low:.4f}",
            )
        return None


def _find_swing_lows(lows: list, window: int = 3):
    """找局部低点。返回 [(index, value), ...]"""
    n = len(lows)
    if n < window * 2 + 1:
        return []
    result = []
    for i in range(window, n - window):
        if lows[i] == min(lows[i - window:i + window + 1]):
            result.append((i, lows[i]))
    return result


def _volume_around(volumes: list, index: int, window: int = 3):
    """计算某个 index 附近的平均成交量"""
    start = max(0, index - window)
    end = min(len(volumes), index + window + 1)
    return sum(volumes[start:end]) / (end - start)
