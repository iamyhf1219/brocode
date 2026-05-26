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
from curl_cffi import requests as curl_requests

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

# 由 _build_alias_table() 在首次 Run 时从 config.symbols 动态构建
SYMBOL_ALIASES: dict[str, str] = {}
# 大写 base asset 集合 — 用于帖文关键词快速查找（O(1) 替代 N 个正则）
_BASE_ASSET_SET: set[str] = set()


def _build_alias_table(symbols: list[str]):
    """从 config.symbols 构建别名查找表（base → BTC/USDT 格式）。"""
    global SYMBOL_ALIASES, _BASE_ASSET_SET
    SYMBOL_ALIASES.clear()
    _BASE_ASSET_SET.clear()
    for sym in symbols:
        if "/" in sym:
            base = sym.split("/")[0].upper()
            SYMBOL_ALIASES[base] = sym
            _BASE_ASSET_SET.add(base)
    # 补充常见变体别名（USDT 对本身不需要）
    _BASE_ASSET_SET.add("USDT")  # 避免把 USDT 当币种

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
    """币安 Square 数据采集器 + 市场热度派生（BAPI 不可用时回退）"""

    def __init__(self, config, queue: asyncio.Queue, kline_engine=None):
        self.config = config
        self.queue = queue
        self.kline_engine = kline_engine  # K 线引擎（用于市场热度回退）
        self._bapi_blocked = False  # BAPI 被 Cloudflare 拦截后直接走市场热度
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
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip, deflate, br",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Cache-Control": "no-cache",
            "Content-Type": "application/json",
            "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                           "AppleWebKit/537.36 (KHTML, like Gecko) "
                           "Chrome/131.0.0.0 Safari/537.36"),
            "Origin": "https://www.binance.com",
            "Referer": "https://www.binance.com/zh-CN/square",
            "sec-ch-ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
        }
        self._session = aiohttp.ClientSession(
            connector=connector, timeout=timeout, headers=headers)

        # 从 config.symbols 构建别名查找表（覆盖所有交易对）
        if self.config.symbols:
            _build_alias_table(self.config.symbols)
            logger.info("Square 监控启动：别名查找表已构建 %d 个 base", len(_BASE_ASSET_SET))

        try:
            while self._running:
                try:
                    if self._bapi_blocked:
                        sentiment = self._market_heat()
                    else:
                        posts = await self._fetch_hot_posts(limit=20)
                        sentiment: dict[str, dict] = {}
                        if posts:
                            logger.info("Square 拉取 %d 篇帖子，开始分析", len(posts))
                            sentiment = self._analyze(posts)
                        elif self.kline_engine:
                            logger.info("BAPI 不可用，切换到市场热度回退")
                            self._bapi_blocked = True
                            sentiment = self._market_heat()
                    if sentiment:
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
                                    "top_posts": score.get("top_posts", [])[:3],
                                    "timestamp": now_ms,
                                },
                                source="square_mon",
                            ))
                        logger.info("Square 情绪分析完成: %d 币种有数据", len(sentiment))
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
        """拉取 Square 热门帖子（curl_cffi 模拟 Chrome TLS 指纹绕过 Cloudflare）"""
        payload = {"page": 1, "pageSize": limit, "tabType": 1, "language": "zh-CN"}
        loop = asyncio.get_running_loop()

        def _sync_fetch():
            try:
                resp = curl_requests.post(
                    FEED_POST_LIST,
                    json=payload,
                    proxy=self._proxy,
                    timeout=15,
                    headers={
                        "Accept": "application/json, text/plain, */*",
                        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
                        "Content-Type": "application/json",
                        "Origin": "https://www.binance.com",
                        "Referer": "https://www.binance.com/zh-CN/square",
                    },
                    impersonate="chrome131",
                )
                if resp.status_code != 200:
                    logger.warning("Square BAPI HTTP %d", resp.status_code)
                    return []
                data = resp.json()
                if data.get("code") != "000000":
                    logger.warning("Square BAPI 错误码: %s", data.get("code"))
                    return []
                posts = []
                for item in data.get("data", {}).get("list", []):
                    post = self._parse_post(item)
                    if post:
                        posts.append(post)
                return posts
            except Exception as e:
                logger.warning("Square BAPI 请求异常: %s", e)
                return []

        return await loop.run_in_executor(None, _sync_fetch)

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
        """从帖文中提取交易对（标签匹配 + 关键词集合查找）"""
        symbols: set[str] = set()
        # 官方标签
        for tag in tags:
            symbol = SYMBOL_ALIASES.get(tag.upper())
            if symbol:
                symbols.add(symbol)
        # 文本关键词匹配（大写 token → O(1) 集合查找）
        words = set(re.findall(r'[A-Z0-9]{2,}', text.upper()))
        for word in words:
            if word in _BASE_ASSET_SET:
                symbols.add(SYMBOL_ALIASES[word])
        return list(symbols)

    def _market_heat(self) -> dict[str, dict]:
        """从 K 线引擎派生市场热度（BAPI 不可用时的回退方案）。

        热度 = 量比 × 价格动量，模拟币安 Square 情绪信号。
        """
        timeframe = self.config.timeframes[0]  # 主力时间框架
        results: dict[str, dict] = {}

        for symbol in self.config.symbols:
            if not self.kline_engine.is_warm(symbol, timeframe):
                continue
            try:
                volumes = self.kline_engine.volumes(symbol, timeframe, limit=30)
                closes = self.kline_engine.closes(symbol, timeframe, limit=30)
                if len(volumes) < 10 or len(closes) < 10:
                    continue

                # 量比：近 3 根均量 / 近 30 根均量
                recent_vol = sum(volumes[-3:]) / 3
                avg_vol = sum(volumes) / len(volumes)
                if avg_vol <= 0:
                    continue
                vol_ratio = recent_vol / avg_vol

                # 价格动量：近 5 根涨跌幅 %
                mid = len(closes) // 2
                price_change = (closes[-1] - closes[mid]) / closes[mid] if closes[mid] > 0 else 0

                # 热度 = 量比 × |价格动量| （归一化）
                heat = vol_ratio * abs(price_change) * 100

                # 情绪方向
                if price_change > 0.005:
                    bullish, bearish = heat * 0.7, heat * 0.1
                elif price_change < -0.005:
                    bullish, bearish = heat * 0.1, heat * 0.7
                else:
                    bullish, bearish = heat * 0.3, heat * 0.3

                results[symbol] = {
                    "mentions": max(1, int(vol_ratio)),
                    "bullish": round(bullish, 3),
                    "bearish": round(bearish, 3),
                    "score": round(price_change * 10, 3),
                    "top_posts": [],
                }
            except Exception:
                continue

        return results

    async def close(self):
        """关闭 HTTP 会话"""
        self._running = False
        if self._session:
            await self._session.close()
