"""
数据层编排 — 协调 WebSocket 管理 + K线引擎 + Square 监控。

启动流程：
1. REST API 回填历史 K 线（预热指标）
2. 启动 WebSocket 实时订阅
3. 启动 Square 热度监控（可选，独立协程）
"""

import asyncio
from shared.data_feed import DataFeed
from .ws_manager import WSManager
from .kline_engine import KlineEngine
from .square_mon import SquareMonitor


class DataLayer:
    def __init__(self, config, kline_queue: asyncio.Queue):
        self.config = config
        self.kline_queue = kline_queue
        self.kline_engine = KlineEngine(config.warmup_bars)
        self.ws = WSManager(config, kline_queue)
        # Square 监控（可选，传入 KlineEngine 用于市场热度回退）
        self.square_mon = None
        if config.square_enabled:
            self.square_mon = SquareMonitor(config, kline_queue, self.kline_engine)

    async def backfill(self, feed: DataFeed):
        """
        用 REST API 拉取历史 K 线数据，预热 K 线引擎。
        确保信号层的指标（如 EMA(21)）在启动时有足够数据。
        """
        for symbol in self.config.symbols:
            for tf in self.config.timeframes:
                klines = await feed.fetch_klines(symbol, tf, self.config.warmup_bars)
                for k in klines:
                    self.kline_engine.ingest({
                        "symbol": symbol,
                        "timeframe": tf,
                        "timestamp": k[0],
                        "open": k[1],
                        "high": k[2],
                        "low": k[3],
                        "close": k[4],
                        "volume": k[5],
                    })

    async def run(self):
        """启动实时数据采集（WS + Square 监控并发）"""
        await self.ws.run()

    async def close(self):
        """关闭所有数据源"""
        await self.ws.close()
        if self.square_mon:
            await self.square_mon.close()
