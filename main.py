"""
BroCode 自动化交易系统 — 主入口。

启动流程：
  1. 加载配置 → 2. 创建队列 → 3. 初始化五层 → 4. 回填预热
  5. reconcile 状态重建 → 6. 启动 Dashboard → 7. 启动所有协程

优化点：
- 回填使用 run_in_executor 避免阻塞事件循环
- 信号处理兼容 Windows（无 add_signal_handler 时用 KeyboardInterrupt）
- Dashboard 线程干净退出
- aiohttp 强制 ThreadedResolver 避免 aiodns 在 GFW 下 DNS 失败
"""

import asyncio
import signal
import sys
import threading
import logging

# aiodns 在 GFW 环境下无法直连 DNS，强制 aiohttp 使用系统 DNS
import aiohttp.resolver
import aiohttp.connector
aiohttp.resolver.DefaultResolver = aiohttp.resolver.ThreadedResolver
aiohttp.connector.DefaultResolver = aiohttp.resolver.ThreadedResolver

from shared.config import load_config
from shared.message import Message, MsgType
from shared.app_state import AppState
from data_layer.data_layer import DataLayer
from data_layer.top_gainers import fetch_top_gainers
from signal_layer.signal_layer import SignalLayer
from risk_layer.risk_layer import RiskLayer
from exec_layer.exec_layer import ExecLayer
from evo_layer.evo_layer import EvoLayer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("brocode")


async def backfill_kline_engine(config, engine):
    """
    REST API 回填历史 K 线，预热指标。

    使用 run_in_executor 避免同步 ccxt 调用阻塞事件循环。
    """
    import ccxt
    loop = asyncio.get_running_loop()

    def _fetch():
        ccxt_opts = {"enableRateLimit": True}
        if config.proxy:
            ccxt_opts["proxies"] = {"http": config.proxy, "https": config.proxy}
        rest = ccxt.binance(ccxt_opts)
        if config.mode == "testnet":
            rest.set_sandbox_mode(True)
        total = 0
        try:
            for symbol in config.symbols:
                for tf in config.timeframes:
                    klines = rest.fetch_ohlcv(symbol, tf, limit=config.warmup_bars)
                    for k in klines:
                        engine.ingest({
                            "symbol": symbol, "timeframe": tf,
                            "timestamp": k[0], "open": k[1], "high": k[2],
                            "low": k[3], "close": k[4], "volume": k[5],
                        })
                        total += 1
        finally:
            if hasattr(rest, "close"):
                rest.close()
        return total

    return await loop.run_in_executor(None, _fetch)


async def reconcile(config, exec_layer):
    """启动时从交易所重建持仓/挂单状态"""
    await exec_layer.reconcile()
    balance = exec_layer.app_state.initial_balance
    if balance > 0:
        logger.info(f"账户余额: {balance:,.2f} USDT")
    else:
        logger.info("账户余额: 待获取")
    logger.info("持仓/挂单状态重建完成")


async def shutdown(exec_layer, data_layer, queues: list[asyncio.Queue]):
    """优雅停机：停信号 → 撤挂单 → flush → 关连接"""
    logger.info("开始优雅停机...")

    # 1. 向所有队列发 SHUTDOWN
    for q in queues:
        await q.put(Message(type=MsgType.SHUTDOWN, payload={}, source="main"))

    # 2. 撤所有挂单
    try:
        orders = await exec_layer.exchange.fetch_open_orders()
        for o in orders:
            try:
                await exec_layer.exchange.cancel_order(o["id"], o["symbol"])
            except Exception:
                pass
        logger.info(f"已撤 {len(orders)} 个挂单")
    except Exception as e:
        logger.warning(f"撤单异常: {e}")

    # 3. 关连接
    await data_layer.close()
    await exec_layer.close()

    logger.info("系统已安全退出")


async def main():
    config = load_config("config.yaml")
    logger.info(f"模式: {config.mode} | 交易对: {config.symbols} | "
                f"策略: {[s.name for s in config.strategies if s.enabled]}")

    app_state = AppState()

    # 通信队列
    kline_queue = asyncio.Queue(maxsize=2000)
    signal_queue = asyncio.Queue(maxsize=500)
    order_queue = asyncio.Queue(maxsize=200)
    trade_queue = asyncio.Queue(maxsize=500)
    param_queue = asyncio.Queue(maxsize=50)

    # 初始化各层
    data_layer = DataLayer(config, kline_queue)
    signal_layer = SignalLayer(
        config, kline_queue, signal_queue,
        data_layer.kline_engine, app_state,
    )
    risk_layer = RiskLayer(config, signal_queue, order_queue, app_state)
    exec_layer = ExecLayer(config, order_queue, trade_queue, app_state,
                          kline_engine=data_layer.kline_engine)
    evo_layer = EvoLayer(trade_queue, param_queue, app_state,
                        config=config, strategies=signal_layer.strategies,
                        kline_engine=data_layer.kline_engine)

    # Dashboard 提前启动（独立线程），不受回填阻塞
    def _start_dashboard():
        import uvicorn
        from dashboard.app import app as dash_app, set_app_state
        set_app_state(app_state, engine=data_layer.kline_engine,
                      signal_queue=signal_queue)
        uvicorn.run(dash_app, host="0.0.0.0", port=config.dashboard_port,
                    log_level="warning")

    dash_thread = threading.Thread(target=_start_dashboard, daemon=True)
    dash_thread.start()
    logger.info(f"Dashboard: http://localhost:{config.dashboard_port}")

    # 注册优雅停机
    all_queues = [kline_queue, signal_queue, order_queue, trade_queue, param_queue]

    async def _do_shutdown():
        await shutdown(exec_layer, data_layer, all_queues)

    loop = asyncio.get_running_loop()
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(
                sig, lambda: asyncio.create_task(_do_shutdown()))
    except NotImplementedError:
        pass  # Windows

    # 启动所有协程（回填不阻塞 — data_layer / gainers 先跑起来）
    async def _backfill_and_reconcile():
        logger.info("正在回填历史 K 线...")
        try:
            count = await backfill_kline_engine(config, data_layer.kline_engine)
            logger.info(f"回填完成: {count} 根 K 线")
        except Exception as e:
            logger.warning(f"回填失败: {e}，将在 WS 连接后自然预热")
        await reconcile(config, exec_layer)

    try:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(data_layer.run(), name="data")
            tg.create_task(fetch_top_gainers(app_state, proxy=config.proxy), name="gainers")
            tg.create_task(_backfill_and_reconcile(), name="backfill")
            tg.create_task(signal_layer.run(), name="signal")
            tg.create_task(risk_layer.run(), name="risk")
            tg.create_task(exec_layer.run(), name="exec")
            tg.create_task(evo_layer.run(), name="evo")
            if data_layer.square_mon:
                tg.create_task(data_layer.square_mon.run(), name="square")
    except* Exception as eg:
        import traceback
        for exc in eg.exceptions:
            logger.error(f"任务异常: {type(exc).__name__}: {exc}")
            logger.error(traceback.format_exc())
        await _do_shutdown()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
