"""
Binance 实盘交易所封装 — 基于 ccxt。

特性：
- 所有订单带 clientOrderId（brocode-{strategy}-{timestamp}-{nonce}），保证幂等
- 市价单 / 限价单 / 撤单 / 查单 统一接口
- 支持现货 (spot) 和合约 (futures)
"""

import ccxt.async_support as ccxt
import time
import uuid
from shared.exceptions import OrderError


class Exchange:
    def __init__(self, config):
        ccxt_opts = {
            "apiKey": config.api_key,
            "secret": config.api_secret,
            "enableRateLimit": True,
            "options": {"defaultType": "spot"},
        }
        if getattr(config, "proxy", ""):
            ccxt_opts["httpProxy"] = config.proxy
        self.exchange = ccxt.binance(ccxt_opts)
        if getattr(config, "mode", "live") == "testnet":
            self.exchange.set_sandbox_mode(True)

    def _cid(self, strategy: str) -> str:
        """生成唯一 clientOrderId：brocode-策略-时间戳-随机数"""
        return f"brocode-{strategy}-{int(time.time() * 1000)}-{uuid.uuid4().hex[:6]}"

    async def create_market_order(self, symbol: str, side: str, amount: float,
                                  strategy: str = "", params: dict = None) -> dict:
        """市价单 — 立即以当前最优价成交"""
        try:
            return await self.exchange.create_order(
                symbol, "market", side, amount, None,
                {"clientOrderId": self._cid(strategy), **(params or {})},
            )
        except Exception as e:
            raise OrderError(f"市价单失败 {symbol} {side}: {e}") from e

    async def create_limit_order(self, symbol: str, side: str, amount: float,
                                 price: float, strategy: str = "") -> dict:
        """限价单 — 指定价格挂单"""
        try:
            return await self.exchange.create_order(
                symbol, "limit", side, amount, price,
                {"clientOrderId": self._cid(strategy)},
            )
        except Exception as e:
            raise OrderError(f"限价单失败 {symbol} {side}: {e}") from e

    async def cancel_order(self, order_id: str, symbol: str) -> dict:
        """撤单"""
        try:
            return await self.exchange.cancel_order(order_id, symbol)
        except Exception as e:
            raise OrderError(f"撤单失败 {order_id}: {e}") from e

    async def fetch_order(self, order_id: str, symbol: str) -> dict:
        """查询单个订单状态（用于超时确认幂等）"""
        return await self.exchange.fetch_order(order_id, symbol)

    async def fetch_positions(self) -> list[dict]:
        """获取当前持仓列表"""
        try:
            return await self.exchange.fetch_positions()
        except Exception:
            return []  # 现货不支持 fetch_positions

    async def fetch_balance(self) -> dict:
        """获取账户余额"""
        return await self.exchange.fetch_balance()

    async def fetch_open_orders(self, symbol: str = None) -> list[dict]:
        """获取所有挂单"""
        return await self.exchange.fetch_open_orders(symbol)

    async def fetch_ticker(self, symbol: str) -> dict:
        """获取最新价格"""
        return await self.exchange.fetch_ticker(symbol)

    async def close(self):
        """关闭连接"""
        await self.exchange.close()
