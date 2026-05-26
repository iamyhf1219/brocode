"""
符号预筛选 — 基于成交量过滤低流动性币种。

每个周期在策略评估前运行，从 432 个币种中筛选出 ~30-50 个
有足够成交活跃度的标的。BTC/ETH 始终保留作为市场基准。
"""

import logging
import time
from data_layer.kline_engine import KlineEngine

logger = logging.getLogger(__name__)


class SymbolFilter:
    def __init__(self, engine: KlineEngine, config=None):
        self.engine = engine
        cfg = config or {}
        self.enabled = cfg.get("enabled", True)
        self.min_notional_5m = cfg.get("min_notional_5m", 5000.0)
        self.vol_spike_ratio = cfg.get("vol_spike_ratio", 1.2)
        self.max_symbols = cfg.get("max_symbols", 50)
        self.cache_seconds = cfg.get("cache_seconds", 60)
        self._cache: dict = {}
        self._always_pass = {"BTC/USDT", "ETH/USDT"}

    def get_active_symbols(self, all_symbols: list[str]) -> list[str]:
        if not self.enabled:
            return all_symbols

        now = time.time()
        cache_key = "v1"
        last_ts = self._cache.get("ts", 0)
        if last_ts and now - last_ts < self.cache_seconds:
            return self._cache.get("symbols", all_symbols)

        scored = []
        for sym in all_symbols:
            if not self.engine.is_warm(sym, "5m"):
                continue
            closes = self.engine.closes(sym, "5m", 2)
            volumes = self.engine.volumes(sym, "5m", 22)
            if not closes or len(volumes) < 2:
                continue

            price = closes[-1]
            latest_vol = volumes[-1]
            avg_vol = sum(volumes[:-1]) / (len(volumes) - 1) if len(volumes) > 1 else 0
            notional = price * latest_vol

            if sym in self._always_pass:
                scored.append((sym, notional))
                continue

            if avg_vol <= 0:
                continue
            if notional < self.min_notional_5m:
                continue
            if latest_vol < avg_vol * self.vol_spike_ratio:
                continue

            scored.append((sym, notional))

        scored.sort(key=lambda x: x[1], reverse=True)

        # BTC/ETH 始终在最前面
        always = [s for s, _ in scored if s in self._always_pass]
        rest = [s for s, _ in scored if s not in self._always_pass]

        # 如果通过筛选的币种太少（数据不足或市场低波动），退化为按成交量取 Top N
        if len(rest) < 10:
            warm = []
            for sym in all_symbols:
                if sym in self._always_pass:
                    continue
                if not self.engine.is_warm(sym, "5m"):
                    continue
                closes = self.engine.closes(sym, "5m", 2)
                volumes = self.engine.volumes(sym, "5m", 2)
                if closes and volumes:
                    warm.append((sym, closes[-1] * volumes[-1]))
            warm.sort(key=lambda x: x[1], reverse=True)
            rest = [s for s, _ in warm[:self.max_symbols - len(always)]]

        result = always + rest[:self.max_symbols - len(always)]

        self._cache = {"ts": now, "symbols": result}
        logger.info(
            "筛选结果: %d/%d 币种通过 | 最低成交额=%.0fUSDT 量比=%.1fx",
            len(result), len(all_symbols), self.min_notional_5m, self.vol_spike_ratio,
        )
        return result
