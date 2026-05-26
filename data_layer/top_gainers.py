"""
每30秒获取币安 USDT 永续合约涨幅榜 Top 10 及全市场资金费率。
同时计算主流币合约涨幅榜（BTC/ETH/BNB/SOL 等头部币种）。
"""

import asyncio
import logging
import time

logger = logging.getLogger(__name__)

BINANCE_FAPI_TICKER = "https://fapi.binance.com/fapi/v1/ticker/24hr"
BINANCE_FAPI_FUNDING = "https://fapi.binance.com/fapi/v1/premiumIndex"

# 主流合约币种（市值前十 USDT 永续合约）
MAINSTREAM_COINS = {
    "BTC", "ETH", "BNB", "SOL", "XRP", "ADA", "DOGE", "AVAX",
    "DOT", "LINK", "TRX", "TON", "LTC", "UNI", "SUI", "SHIB",
}


def _build_opener(proxy: str = None):
    import urllib.request
    opener = urllib.request.build_opener()
    if proxy:
        opener.add_handler(urllib.request.ProxyHandler({
            "http": proxy, "https": proxy,
        }))
    return opener


async def fetch_top_gainers(app_state, proxy: str = None):
    """后台循环：每30秒拉取涨幅榜 + 资金费率"""

    def _fetch_gainers(opener):
        import json, urllib.request
        req = urllib.request.Request(BINANCE_FAPI_TICKER)
        with opener.open(req, timeout=15) as resp:
            raw = resp.read().decode()
        tickers = json.loads(raw)
        usdt_pairs = []
        mainstream_pairs = []
        for t in tickers:
            sym = t.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            name = sym.replace("USDT", "")
            change = float(t.get("priceChangePercent", 0) or 0)
            last = float(t.get("lastPrice", 0) or 0)
            item = {
                "symbol": name,
                "price": last,
                "change_pct": round(change, 2),
            }
            usdt_pairs.append(item)
            if name in MAINSTREAM_COINS:
                mainstream_pairs.append(item)
        usdt_pairs.sort(key=lambda x: x["change_pct"], reverse=True)
        mainstream_pairs.sort(key=lambda x: x["change_pct"], reverse=True)
        return usdt_pairs[:10], mainstream_pairs[:10]

    def _fetch_funding(opener):
        import json, urllib.request
        req = urllib.request.Request(BINANCE_FAPI_FUNDING)
        with opener.open(req, timeout=15) as resp:
            raw = resp.read().decode()
        data = json.loads(raw)
        rates = {}
        for item in data:
            sym = item.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            rate = float(item.get("lastFundingRate", 0) or 0)
            rates[sym.replace("USDT", "")] = round(rate * 100, 4)  # convert to percentage
        return rates

    opener = _build_opener(proxy)

    while True:
        try:
            loop = asyncio.get_running_loop()
            gainers, mainstream = await loop.run_in_executor(None, _fetch_gainers, opener)

            now = time.time()
            if gainers:
                gainers[0]["_fetched_at"] = now
                async with app_state.lock:
                    app_state.top_gainers = gainers
                logger.info("涨幅榜更新: %s",
                            ", ".join(f"{g['symbol']} {g['change_pct']:+.1f}%" for g in gainers[:5]))
            if mainstream:
                mainstream[0]["_fetched_at"] = now
                async with app_state.lock:
                    app_state.top_mainstream = mainstream
                logger.info("主流币涨幅: %s",
                            ", ".join(f"{m['symbol']} {m['change_pct']:+.1f}%" for m in mainstream[:5]))
        except Exception as e:
            logger.warning(f"获取涨幅榜失败: {e}")

        try:
            loop = asyncio.get_running_loop()
            rates = await loop.run_in_executor(None, _fetch_funding, opener)

            if rates:
                async with app_state.lock:
                    app_state.funding_rates = rates
                count = len(rates)
                extreme = [(s, r) for s, r in rates.items() if abs(r) > 0.5]
                logger.info("资金费率已更新: %d 个币种%s",
                            count,
                            " | 极值: " + ", ".join(f"{s} {r:+.2f}%" for s, r in sorted(extreme, key=lambda x: -abs(x[1]))[:5]) if extreme else "")
        except Exception as e:
            logger.warning(f"获取资金费率失败: {e}")

        await asyncio.sleep(30)
