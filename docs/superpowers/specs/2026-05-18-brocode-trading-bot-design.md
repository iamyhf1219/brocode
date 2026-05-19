# BroCode 自动化交易系统 — 设计规格

## 概述

基于 Binance 的全自动加密货币交易系统。Python asyncio 单进程架构，五层流水线 + Dashboard，ccxt 接入。

## 架构

```
数据层 → 信号层 → 风控层 → 执行层
  ↑        ↑        ↑        │
  └────────┴────────┴────────┤ trade_queue
              ↑              ↓
         param_update    进化层(双通道)
              │              │
          AppState ←── 各层写入 (Dashboard 只读)
```

### 通信机制

- 层间用 `asyncio.Queue` 传递 `Message` 信封
- 状态广播用 `AppState` (dataclass + asyncio.Lock)
- message 格式: `{type, payload, timestamp, source}`

### 各层职责

**数据层**: WebSocket 实时行情、K线引擎(回填预热)、Square热度、新闻、OI/费率
**信号层**: 多策略并发(每symbol独立协程)、信号融合排序、冷却节流、预热期静默
**风控层**: 全局敞口管控、熔断器、杠杆/仓位尺寸校验
**执行层**: 订单状态机、幂等(clientOrderId)、滑点保护、超时降级、死信队列
**进化层**: 内部复盘→提取规则、外部投喂→吸收规则、KB用SQLite+向量检索、冲突消解

### 关键设计决策

1. **启动重建**: reconcile() 先拉持仓/挂单/成交，重建内存状态再启动信号
2. **配置分段**: static(需重启) / dynamic(热加载+进化层写回)
3. **DataFeed抽象**: 接口统一 Live 和 Backtest，回测实盘同一套策略代码
4. **Exchange抽象**: LiveExchange/PaperExchange，本地模拟撮合验证
5. **分级容错**: 风控/执行不得容错；数据层指数退避重连；进化层故障不影响主链路
6. **优雅停机**: 停信号→撤挂单→flush进化层→关WS

## 目录结构

```
brocode/
├── main.py
├── config.yaml
├── data_layer/     # ws_manager, kline_engine, square_mon, news_engine
├── signal_layer/   # base, trend, heat, event, fusion
├── risk_layer/     # risk_mgr, circuit_breaker
├── exec_layer/     # order_mgr, pos_mgr, stop_loss, exchange, paper_exchange
├── evo_layer/      # trade_review, param_opt, know_base
├── dashboard/      # app.py (静态HTML + /api SSE推送)
└── shared/         # message.py, app_state.py, config.py, data_feed.py
```

## 技术栈

- Python 3.11+ asyncio (TaskGroup)
- ccxt + ccxt.pro (WebSocket)
- SQLite + sentence-transformers (知识库)
- YAML (配置)
- Sanic/FastAPI (Dashboard API)
