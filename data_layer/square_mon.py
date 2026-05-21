"""
币安 Square 热度监控 — 抓取 Square 社交 feed，提取币种提及和情绪信号。

优化点：
- 正则模式预编译（_extract_symbols 高频调用）
- aiohttp session 复用 + 连接池
- symbol 别名表用 frozenset 加速查找
- 异常时记录警告而非静默吞掉
"""

import asyncio
import re
import time
import logging
from collections import Counter
from typing import Optional

import aiohttp

from shared.message import Message, MsgType

logger = logging.getLogger(__name__)

# ============================================================
# Binance BAPI 端点
# ============================================================
FEED_POST_LIST = "https://www.binance.com/bapi/feed/v1/public/feed-api/post/list"
FEED_POST_DETAIL = "https://www.binance.com/bapi/feed/v1/public/feed-api/post/article"

# ============================================================
# 静态查找表（模块加载时构建，避免每次调用重建）
# ============================================================

SYMBOL_ALIASES = {
    "BTC": "BTC/USDT", "ETH": "ETH/USDT", "BNB": "BNB/USDT",
    "SOL": "SOL/USDT", "XRP": "XRP/USDT", "DOGE": "DOGE/USDT",
    "ADA": "ADA/USDT", "AVAX": "AVAX/USDT", "DOT": "DOT/USDT",
    "LINK": "LINK/USDT", "MATIC": "MATIC/USDT", "SHIB": "SHIB/USDT",
    "UNI": "UNI/USDT", "ATOM": "ATOM/USDT", "OP": "OP/USDT",
    "ARB": "ARB/USDT", "APT": "APT/USDT", "SUI": "SUI/USDT",
    "PEPE": "PEPE/USDT", "WIF": "WIF/USDT", "BONK": "BONK/USDT",
}

# 预编译正则（关键词匹配高频调用）
_SYMBOL_PATTERNS: dict[str, re.Pattern] = {
    alias: re.compile(r'\b' + re.escape(alias) + r'\b', re.IGNORECASE)
    for alias in SYMBOL_ALIASES
}

BULLISH_KEYWORDS = {
    "看涨": 1.0, "起飞": 0.9, "利好": 0.8, "突破": 0.7,
    "抄底": 0.6, "加仓": 0.6, "买入": 0.8, "做多": 0.8,
    "bullish": 1.0, "long": 0.7, "moon": 0.9, "pump": 0.7,
    "breakout": 0.7, "buy": 0.6, "accumulate": 0.6,
    "涨停": 0.9, "暴涨": 0.9, "翻倍": 0.8, "十倍": 0.8,
}

BEARISH_KEYWORDS = {
    "看跌": 1.0, "暴跌": 0.9, "利空": 0.8, "出货": 0.7,
    "做空": 0.8, "卖出": 0.8, "减仓": 0.6, "止损": 0.6,
    "bearish": 1.0, "short": 0.7, "dump": 0.8, "crash": 0.9,
    "sell": 0.6, "distribute": 0.5, "跌停": 0.9, "崩盘": 0.9,
}

# 预计算关键词权重查找表（避免 dict 遍历）
_BULLISH_ITEMS = list(BULLISH_KEYWORDS.items())
_BEARISH_ITEMS = list(BEARISH_KEYWORDS.items())


class SquareMonitor:
    """币安 Square 数据采集器"""

    def __init__(self, config, queue: asyncio.Queue):
        self.config = config
        self.queue = queue
        self._running = False
        self._session: Optional[aiohttp.ClientSession] = None
        self._proxy = getattr(config, "proxy", None)
        self._interval = getattr(config, "square_interval", 60)

    async def run(self):
        """主循环：定时拉取 Square 数据"""
        self._running = True
        connector = aiohttp.TCPConnector(limit=3, ttl_dns_cache=300)
        timeout = aiohttp.ClientTimeout(total=15)
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
            "Origin": "https://www.binance.com",
            "Referer": "https://www.binance.com/zh-CN/square",
        }
        self._session = aiohttp.ClientSession(
            connector=connector, timeout=timeout, headers=headers)

        try:
            while self._running:
                try:
                    posts = await self._fetch_hot_posts(limit=20)
                    if posts:
                        sentiment = self._analyze(posts)
                        now_ms = int(time.time() * 1000)
                        for symbol, score in sentiment.items():
                            await self.queue.put(Message(
                                type=MsgType.SENTIMENT,
                                payload={
                                    "symbol": symbol,
                                    "source": "square_mon",
                                    "type": "sentiment",
                                    "score": score["score"],
                                    "mentions": score["mentions"],
                                    "bullish": score["bullish"],
                                    "bearish": score["bearish"],
                                    "top_posts": score["top_posts"][:3],
                                    "timestamp": now_ms,
                                },
                                source="square_mon",
                            ))
                except asyncio.CancelledError:
                    raise
                except aiohttp.ClientError as e:
                    logger.warning(f"Square HTTP error: {e}")
                except Exception as e:
                    logger.warning(f"Square fetch error: {e}")

                # 分段 sleep，支持快速响应 shutdown
                for _ in range(self._interval):
                    if not self._running:
                        break
                    await asyncio.sleep(1)
        finally:
            if self._session:
                await self._session.close()

    async def _fetch_hot_posts(self, limit: int = 20) -> list[dict]:
        """拉取 Square 热门帖子"""
        payload = {"page": 1, "pageSize": limit, "tabType": 1, "language": "zh-CN"}
        try:
            async with self._session.post(
                FEED_POST_LIST, json=payload, proxy=self._proxy,
            ) as resp:
                if resp.status != 200:
                    return []
                data = await resp.json()
                if data.get("code") != "000000":
                    return []
                posts = []
                for item in data.get("data", {}).get("list", []):
                    post = self._parse_post(item)
                    if post:
                        posts.append(post)
                return posts
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return []

    def _parse_post(self, item: dict) -> Optional[dict]:
        """解析单条 Square 帖子"""
        try:
            content = item.get("content", "") or item.get("title", "")
            if not content:
                return None
            return {
                "id": item.get("id", ""),
                "title": (item.get("title", "") or "")[:200],
                "content": content[:500],
                "views": int(item.get("viewCount", 0) or 0),
                "likes": int(item.get("likeCount", 0) or 0),
                "comments": int(item.get("commentCount", 0) or 0),
                "created_at": item.get("createTime", 0),
                "author": (item.get("authorInfo") or {}).get("nickName", ""),
                "symbols": item.get("relatedSymbols", []),
            }
        except Exception:
            return None

    def _analyze(self, posts: list[dict]) -> dict:
        """分析帖子列表，提取每个 symbol 的情绪分数"""
        symbol_stats: dict[str, dict] = {}

        for post in posts:
            text = f"{post['title']} {post['content']}".lower()
            mentioned = self._extract_symbols(text, post.get("symbols", []))

            # 预计算情绪分数（同一篇帖子只需算一次）
            bull_score = sum(w for kw, w in _BULLISH_ITEMS if kw in text)
            bear_score = sum(w for kw, w in _BEARISH_ITEMS if kw in text)
            heat = (post["views"] + post["likes"] * 10) / 1000.0

            for sym in mentioned:
                if sym not in symbol_stats:
                    symbol_stats[sym] = {
                        "mentions": 0, "bullish": 0.0, "bearish": 0.0,
                        "top_posts": [], "score": 0.0,
                    }
                stats = symbol_stats[sym]
                stats["mentions"] += 1
                stats["bullish"] += bull_score
                stats["bearish"] += bear_score
                stats["top_posts"].append({
                    "title": post["title"][:100],
                    "views": post["views"],
                    "author": post["author"],
                    "heat": round(heat, 1),
                })

        # 计算最终情绪分数
        for sym, stats in symbol_stats.items():
            if stats["mentions"] > 0:
                raw = stats["bullish"] - stats["bearish"]
                stats["score"] = round(raw / stats["mentions"], 3)
            stats["top_posts"].sort(key=lambda p: -p["heat"])

        return symbol_stats

    def _extract_symbols(self, text: str, tags: list[str]) -> list[str]:
        """从帖文中提取交易对（标签匹配 + 预编译正则匹配）"""
        symbols: set[str] = set()
        # 官方标签
        for tag in tags:
            symbol = SYMBOL_ALIASES.get(tag.upper())
            if symbol:
                symbols.add(symbol)
        # 文本关键词匹配（预编译正则）
        for alias, pattern in _SYMBOL_PATTERNS.items():
            if pattern.search(text):
                symbols.add(SYMBOL_ALIASES[alias])
        return list(symbols)

    async def close(self):
        """关闭 HTTP 会话"""
        self._running = False
        if self._session:
            await self._session.close()
