"""
WebSocket 管理器 — 通过 raw aiohttp 订阅 Binance 实时行情。

特性：
- 自动重连（指数退避，最大 60s）
- 多 symbol x 多 timeframe 并发订阅（多连接分批，每批 ≤150 流）
- K 线数据推送到 asyncio.Queue 供下游消费
"""

import asyncio
import json
import logging

import aiohttp
from shared.message import Message, MsgType

logger = logging.getLogger(__name__)

# Binance WS 端点（行情数据公开，testnet 不提供行情流，统一走正式线）
WS_LIVE = "wss://stream.binance.com:9443/stream"
WS_BASE = "wss://stream.binance.com:9443/ws"
MAX_STREAMS_PER_CONN = 150


class WSManager:
    def __init__(self, config, kline_queue: asyncio.Queue):
        self.config = config
        self.queue = kline_queue
        self._running = False
        self._proxy = getattr(config, "proxy", None)
        self._session: aiohttp.ClientSession | None = None
        self._batch_tasks: list[asyncio.Task] = []
        self._streams: list[str] = []

    async def run(self):
        """主循环：构建流列表，按 batch 分发到多个连接"""
        self._running = True
        # 构建流名称列表
        for symbol in self.config.symbols:
            symbol_id = symbol.replace("/", "").lower()
            for tf in self.config.timeframes:
                self._streams.append(f"{symbol_id}@kline_{tf}")

        # 分批（每批 ≤150 个流，单连接稳定）
        batches = []
        for i in range(0, len(self._streams), MAX_STREAMS_PER_CONN):
            batches.append(self._streams[i:i + MAX_STREAMS_PER_CONN])

        logger.info(f"WS 订阅 {len(self._streams)} 个流，分 {len(batches)} 批: "
                    f"{[len(b) for b in batches]}")

        self._session = aiohttp.ClientSession()

        # 每批一个独立连接
        for idx, batch in enumerate(batches):
            task = asyncio.create_task(self._run_batch(idx, batch))
            self._batch_tasks.append(task)

        # 等所有 batch 完成（正常不会，除非全部断开且放弃重连）
        if self._batch_tasks:
            await asyncio.gather(*self._batch_tasks, return_exceptions=True)

    async def _run_batch(self, batch_id: int, streams: list[str]):
        """单个 batch 的连接循环：连接 → 收消息 → 断连 → 重试"""
        url = f"{WS_LIVE}?streams={'/'.join(streams)}"
        retry_delay = 1

        while self._running:
            try:
                async with self._session.ws_connect(
                    url, proxy=self._proxy, autoping=True,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as ws:
                    retry_delay = 1
                    logger.info(f"WS batch-{batch_id} 连接成功 ({len(streams)} 流)")
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await self._handle(msg.data)
                        elif msg.type == aiohttp.WSMsgType.CLOSED:
                            break
                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            break
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                logger.warning(f"WS batch-{batch_id} 断开: {e}，{retry_delay}s 后重连")
            except Exception as e:
                logger.warning(f"WS batch-{batch_id} 异常: {e}，{retry_delay}s 后重连")

            if not self._running:
                break
            retry_delay = min(retry_delay * 2, 60)
            await asyncio.sleep(retry_delay)

    async def _handle(self, raw: str):
        """解析 Binance 组合流消息，推入队列"""
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return

        # 组合流包裹格式: {"stream":"btcusdt@kline_1m","data":{...}}
        stream_name = data.get("stream", "")
        kline_data = data.get("data", {})

        if "@kline_" not in stream_name:
            return

        k = kline_data.get("k", {})
        if not k:
            return

        # stream_name 如 "btcusdt@kline_1m" → symbol="BTC/USDT", timeframe="1m"
        symbol_part, _, tf = stream_name.partition("@kline_")
        symbol = symbol_part.upper()
        # 将 BTCUSDT → BTC/USDT
        for quote in ("USDT", "USDC", "BTC", "ETH", "BNB"):
            if symbol.endswith(quote) and symbol != quote:
                symbol = f"{symbol[:-len(quote)]}/{quote}"
                break

        await self.queue.put(Message(
            type=MsgType.KLINE,
            payload={
                "symbol": symbol,
                "timeframe": tf,
                "timestamp": k["t"],
                "open": float(k["o"]),
                "high": float(k["h"]),
                "low": float(k["l"]),
                "close": float(k["c"]),
                "volume": float(k["v"]),
            },
            source="ws_manager",
        ))

    async def close(self):
        """关闭所有 WebSocket 连接"""
        self._running = False
        for task in self._batch_tasks:
            if not task.done():
                task.cancel()
        if self._session:
            await self._session.close()
