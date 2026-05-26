"""
六阶段择时策略 — 纯 K 线结构分析，实现 bit浪浪 的六阶段择时模型。

阶段检测基于 swing highs/lows 和价格结构，不依赖任何技术指标。
只对阶段 1/2/4 产生 long 信号；阶段 5/6 产生 exit_long。
"""

from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine


class StructureStrategy(BaseStrategy):
    def describe(self) -> dict | None:
        return {
            "name": "浪浪·六阶段择时",
            "category": "entry",
            "condition": "K线结构识别阶段1(启动)/2(小分歧)/4(二波)，过滤阶段3/5/6",
            "action": "仅阶段1/2/4产生 long 信号，置信度 0.65-0.80；阶段5/6产生 exit",
            "confidence_modifier": 0.10,
            "source": "knowledge",
            "source_detail": "bit浪浪",
        }

    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        tf = self.params.get("timeframe", "15m")
        window = self.params.get("swing_window", 5)

        if not engine.is_warm(symbol, tf):
            return None

        closes = engine.closes(symbol, tf, 60)
        highs = engine.highs(symbol, tf, 60)
        lows = engine.lows(symbol, tf, 60)
        volumes = engine.volumes(symbol, tf, 60)
        if len(closes) < 40:
            return None

        swing_highs, swing_lows = _find_swings(highs, lows, window)

        stage, confidence = _identify_stage(closes, highs, lows, volumes, swing_highs, swing_lows)
        if stage in (1, 2, 4):
            names = {1: "启动", 2: "小分歧", 4: "二波"}
            return Signal(
                symbol=symbol, direction="long",
                confidence=confidence, strategy="structure",
                reason=f"阶段{stage}·{names[stage]}",
            )
        return None

    async def evaluate_exit(self, symbol: str, engine: KlineEngine,
                            position) -> Signal | None:
        if position is None or position.side != "long":
            return None
        tf = self.params.get("timeframe", "15m")
        window = self.params.get("swing_window", 5)

        if not engine.is_warm(symbol, tf):
            return None

        closes = engine.closes(symbol, tf, 60)
        highs = engine.highs(symbol, tf, 60)
        lows = engine.lows(symbol, tf, 60)
        volumes = engine.volumes(symbol, tf, 60)
        if len(closes) < 40:
            return None

        swing_highs, swing_lows = _find_swings(highs, lows, window)
        stage, _ = _identify_stage(closes, highs, lows, volumes, swing_highs, swing_lows)
        if stage in (5, 6):
            names = {5: "见顶", 6: "下跌"}
            return Signal(
                symbol=symbol, direction="exit_long",
                confidence=0.55, strategy="structure",
                reason=f"阶段{stage}·{names[stage]}",
            )
        return None


def _find_swings(highs: list, lows: list, window: int = 5):
    """找局部极值点。返回 (swing_highs, swing_lows)，每项为 (index, value)。"""
    n = len(highs)
    if n < window * 2 + 1:
        return [], []
    swing_highs = []
    swing_lows = []
    for i in range(window, n - window):
        if highs[i] == max(highs[i - window:i + window + 1]):
            swing_highs.append((i, highs[i]))
        if lows[i] == min(lows[i - window:i + window + 1]):
            swing_lows.append((i, lows[i]))
    return swing_highs, swing_lows


def _identify_stage(closes, highs, lows, volumes, swing_highs, swing_lows):
    """根据价格结构识别当前所处阶段。返回 (stage, confidence)。"""
    n = len(closes)
    current = closes[-1]
    avg_vol_20 = sum(volumes[-21:-1]) / 20 if len(volumes) >= 21 else 0

    # 阶段 1：启动 — 突破 20-bar 最高 + 放量 + 前期振幅小
    high_20 = max(highs[-21:-1])
    range_20 = (high_20 - min(lows[-21:-1])) / high_20 if high_20 > 0 else 0
    if current > high_20 and volumes[-1] > avg_vol_20 * 1.5 and range_20 < 0.04:
        return (1, 0.75)

    # 阶段 3：大分歧 — 近 10 bar 振幅 >5%
    r10 = (max(highs[-10:]) - min(lows[-10:])) / current if current > 0 else 0
    if r10 > 0.05:
        return (3, 0.0)

    # 阶段 4：二波 — 15 bar 收敛后突破
    high_15 = max(highs[-16:-1])
    low_15 = min(lows[-16:-1])
    range_15 = (high_15 - low_15) / high_15 if high_15 > 0 else 1
    prior_max = max(highs[-31:-16]) if len(highs) >= 31 else 0
    if range_15 < 0.05 and current > high_15 and volumes[-1] > avg_vol_20 * 1.3 and prior_max < high_15:
        return (4, 0.80)

    # 阶段 5：见顶 — 更低高点
    if len(swing_highs) >= 2:
        last_sh = swing_highs[-1][1]
        prev_sh = swing_highs[-2][1]
        if last_sh < prev_sh and current < prev_sh * 0.97:
            return (5, 0.55)

    # 阶段 6：下跌 — 连续 3 个更低低点
    if len(swing_lows) >= 3:
        last_3 = [sl[1] for sl in swing_lows[-3:]]
        if last_3[0] > last_3[1] > last_3[2]:
            return (6, 0.55)

    # 阶段 2：小分歧 — 上升趋势 + 回撤 + 更高低点
    if len(swing_highs) >= 2 and len(swing_lows) >= 2:
        sh_rising = swing_highs[-1][1] > swing_highs[-2][1]
        sl_rising = swing_lows[-1][1] > swing_lows[-2][1]
        recent_high = swing_highs[-1][1]
        pullback = (recent_high - current) / recent_high if recent_high > 0 else 0
        if sh_rising and sl_rising and 0.02 < pullback < 0.05:
            return (2, 0.65)

    return (0, 0.0)
