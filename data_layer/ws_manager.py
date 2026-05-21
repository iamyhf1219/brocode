"""
WebSocket 管理器 — 通过 raw aiohttp 订阅 Binance 实时行情。

特性：
- 自动重连（指数退避，最大 60s）
- 多 symbol x 多 timeframe 并发订阅（组合流，单连接）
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


class WSManager:
    def __init__(self, config, kline_queue: asyncio.Queue):
        self.config = config
        self.queue = kline_queue
        self._running = False
        self._retry_delay = 1
        self._proxy = getattr(config, "proxy", None)
        self._ws = None
        self._session: aiohttp.ClientSession | None = None

    async def run(self):
        """主循环：连接组合流，断连自动重试"""
        self._running = True
        # 构建流名称列表
        streams = []
        for symbol in self.config.symbols:
            symbol_id = symbol.replace("/", "").lower()
            for tf in self.config.timeframes:
                streams.append(f"{symbol_id}@kline_{tf}")

        # 行情 WebSocket 始终走公开线（testnet 不提供行情流）
        url = f"{WS_LIVE}?streams={'/'.join(streams)}"
        logger.info(f"WS 订阅 {len(streams)} 个流: {streams}")

        self._session = aiohttp.ClientSession()

        while self._running:
            try:
                async with self._session.ws_connect(
                    url, proxy=self._proxy, autoping=True,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as ws:
                    self._ws = ws
                    self._retry_delay = 1
                    logger.info("WS 连接成功")
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await self._handle(msg.data)
                        elif msg.type == aiohttp.WSMsgType.CLOSED:
                            break
                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            break
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                logger.warning(f"WS 连接断开: {e}，{self._retry_delay}s 后重连")
            except Exception as e:
                logger.warning(f"WS 异常: {e}，{self._retry_delay}s 后重连")

            if self._running:
                self._retry_delay = min(self._retry_delay * 2, 60)
                await asyncio.sleep(self._retry_delay)

    async def _handle(self, raw: str):
        """解析 Binance 组合流消息，推入队列"""
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return

        # 组合流包裹格式: {"stream":"btcusdt@kline_1m","data":{...}}
        stream_name = data.get("stream", "")
        kline_data = data.get("data", {})

        if not stream_name.endswith("@kline_1m") and "_" not in stream_name:
            pass  # 非 kline 消息忽略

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
        """关闭 WebSocket 连接"""
        self._running = False
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._session:
            await self._session.close()
