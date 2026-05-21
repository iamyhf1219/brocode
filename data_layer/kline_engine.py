"""
K 线引擎 — 内存中维护 K 线数据，提供技术指标计算。

特性：
- 回填预热：启动时通过 REST API 拉取历史 K 线，标记 warmup_complete
- 指标计算：EMA、SMA，纯 Python 实现，不依赖第三方库
- 数据访问：按 symbol:timeframe 索引，提供 closes/highs/lows/volumes 便捷方法
"""

from collections import deque
from typing import Optional


class KlineEngine:
    def __init__(self, warmup_bars: int = 200):
        self.warmup_bars = warmup_bars
        # key: "BTC/USDT:1m" → deque of (ts, open, high, low, close, volume)
        self._bars: dict[str, deque] = {}
        self._warm: set[str] = set()  # 已完成预热的 key 集合

    def ingest(self, kline: dict):
        """
        摄入一根 K 线（来自 WS 推送或 REST 回填）。
        同一 timestamp 的 bar 会原地更新（最后一根 bar 实时更新）。
        """
        key = f"{kline['symbol']}:{kline['timeframe']}"
        if key not in self._bars:
            self._bars[key] = deque(maxlen=self.warmup_bars * 2)
        bars = self._bars[key]
        ts = kline["timestamp"]
        # 同一根 bar（最新 bar 实时更新）→ 替换；否则追加
        if bars and bars[-1][0] == ts:
            bars[-1] = (ts, kline["open"], kline["high"], kline["low"],
                        kline["close"], kline["volume"])
        else:
            bars.append((ts, kline["open"], kline["high"], kline["low"],
                         kline["close"], kline["volume"]))
        # 达到预热 bar 数时标记为 warm
        if len(bars) >= self.warmup_bars:
            self._warm.add(key)

    def is_warm(self, symbol: str, timeframe: str) -> bool:
        """该 symbol+timeframe 是否已完成预热（指标计算可用）"""
        return f"{symbol}:{timeframe}" in self._warm

    def get_bars(self, symbol: str, timeframe: str, limit: int = 100) -> list[tuple]:
        """获取最近 limit 根 K 线"""
        key = f"{symbol}:{timeframe}"
        bars = self._bars.get(key, deque())
        return list(bars)[-limit:]

    # --- 便捷数据提取方法 ---

    def closes(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[4] for b in self.get_bars(symbol, timeframe, limit)]

    def highs(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[2] for b in self.get_bars(symbol, timeframe, limit)]

    def lows(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[3] for b in self.get_bars(symbol, timeframe, limit)]

    def volumes(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[5] for b in self.get_bars(symbol, timeframe, limit)]

    # --- 技术指标（纯 Python，零依赖）---

    def ema(self, data: list[float], period: int) -> list[float]:
        """
        指数移动平均 (EMA)。
        k = 2 / (period + 1)，初始值用 SMA 种子。
        前 period-1 个位置填充 0.0，对齐输入长度。
        """
        if len(data) < period:
            return [0.0] * len(data)
        k = 2 / (period + 1)
        # 初始种子：前 period 个值的 SMA
        result = [sum(data[:period]) / period]
        for price in data[period:]:
            result.append(price * k + result[-1] * (1 - k))
        # 前面填充 0，保持与输入等长
        return [0.0] * (period - 1) + result

    def sma(self, data: list[float], period: int) -> list[float]:
        """简单移动平均 (SMA)"""
        if len(data) < period:
            return [0.0] * len(data)
        result = []
        for i in range(len(data)):
            if i < period - 1:
                result.append(0.0)
            else:
                result.append(sum(data[i - period + 1:i + 1]) / period)
        return result

    def rsi(self, data: list[float], period: int = 14) -> Optional[float]:
        """相对强弱指标 (RSI)，返回最新值"""
        if len(data) < period + 1:
            return None
        gains = []
        losses = []
        for i in range(len(data) - period, len(data)):
            delta = data[i] - data[i - 1]
            if delta >= 0:
                gains.append(delta)
                losses.append(0)
            else:
                gains.append(0)
                losses.append(-delta)
        avg_gain = sum(gains) / period
        avg_loss = sum(losses) / period
        if avg_loss == 0:
            return 100.0
        rs = avg_gain / avg_loss
        return 100.0 - (100.0 / (1.0 + rs))

    def atr(self, symbol: str, timeframe: str, period: int = 14) -> float:
        """平均真实波幅 (ATR)，返回最新值"""
        bars = self.get_bars(symbol, timeframe, period + 1)
        if len(bars) < period + 1:
            return 0.0
        tr_list = []
        for i in range(1, len(bars)):
            high = bars[i][2]
            low = bars[i][3]
            prev_close = bars[i - 1][4]
            tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
            tr_list.append(tr)
        return sum(tr_list) / len(tr_list)
