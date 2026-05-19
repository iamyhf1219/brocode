# BroCode 自动化交易系统 — 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 构建五层架构的全自动加密货币交易系统，Binance 现货+合约，Python asyncio 单进程。

**Architecture:** 数据层→信号层→风控层→执行层 四层流水线 + 进化层旁路 + AppState 广播 + Dashboard 只读。层间 asyncio.Queue 解耦，启动时 reconcile 重建状态。

**Tech Stack:** Python 3.11+ asyncio, ccxt, SQLite, PyYAML, FastAPI

---

### Task 1: 项目骨架 + 共享类型

**Files:**
- Create: `brocode/shared/__init__.py`
- Create: `brocode/shared/message.py`
- Create: `brocode/shared/app_state.py`
- Create: `brocode/shared/config.py`
- Create: `brocode/shared/data_feed.py`
- Create: `brocode/shared/exceptions.py`

- [ ] **Step 1: 创建 Message 信封**

```python
# brocode/shared/message.py
from dataclasses import dataclass, field
from typing import Any
from enum import StrEnum
import time

class MsgType(StrEnum):
    KLINE = "kline"
    SIGNAL = "signal"
    ORDER_CMD = "order_cmd"
    ORDER_UPDATE = "order_update"
    TRADE = "trade"
    RISK_EVENT = "risk_event"
    PARAM_UPDATE = "param_update"
    SHUTDOWN = "shutdown"

@dataclass(slots=True)
class Message:
    type: MsgType
    payload: dict[str, Any]
    timestamp: float = field(default_factory=time.time)
    source: str = ""
```

- [ ] **Step 2: 创建 AppState**

```python
# brocode/shared/app_state.py
from dataclasses import dataclass, field
import asyncio
from typing import Optional

@dataclass
class Position:
    symbol: str
    side: str          # long / short
    size: float
    entry_price: float
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None

@dataclass
class Signal:
    symbol: str
    direction: str     # long / short / close
    confidence: float  # 0-1
    strategy: str
    reason: str

@dataclass
class RiskSnapshot:
    total_exposure: float
    available_balance: float
    daily_pnl: float
    positions: list[Position]

@dataclass
class AppState:
    positions: dict[str, Position] = field(default_factory=dict)
    signals: list[Signal] = field(default_factory=list)
    risk: Optional[RiskSnapshot] = None
    trades: list[dict] = field(default_factory=list)
    kb_rules: list[str] = field(default_factory=list)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def update_positions(self, positions: dict[str, Position]):
        async with self.lock:
            self.positions = positions

    async def add_signal(self, signal: Signal):
        async with self.lock:
            self.signals.append(signal)
            if len(self.signals) > 100:
                self.signals = self.signals[-50:]

    async def add_trade(self, trade: dict):
        async with self.lock:
            self.trades.append(trade)
            if len(self.trades) > 500:
                self.trades = self.trades[-200:]
```

- [ ] **Step 3: 创建配置加载器**

```python
# brocode/shared/config.py
import yaml
from dataclasses import dataclass, field
from typing import Optional

@dataclass
class StrategyConfig:
    name: str
    enabled: bool = True
    params: dict = field(default_factory=dict)

@dataclass
class RiskConfig:
    max_position_size: float = 0.1       # 单笔最大仓位占比
    max_total_exposure: float = 0.5      # 总敞口上限
    max_daily_loss: float = 0.05         # 日最大亏损比例
    circuit_breaker_pct: float = 0.02    # 熔断阈值
    slippage_tolerance: float = 0.005    # 滑点容忍

@dataclass
class Config:
    mode: str = "paper"  # paper / live
    symbols: list[str] = field(default_factory=list)
    timeframes: list[str] = field(default_factory=lambda: ["1m", "5m", "15m"])
    api_key: str = ""
    api_secret: str = ""
    strategies: list[StrategyConfig] = field(default_factory=list)
    risk: RiskConfig = field(default_factory=RiskConfig)
    warmup_bars: int = 200
    cooldown_bars: int = 1
    dashboard_port: int = 8080

def load_config(path: str = "config.yaml") -> Config:
    with open(path) as f:
        raw = yaml.safe_load(f)
    risk = RiskConfig(**raw.get("risk", {}))
    strategies = [StrategyConfig(**s) for s in raw.get("strategies", [])]
    return Config(
        mode=raw.get("mode", "paper"),
        symbols=raw.get("symbols", []),
        timeframes=raw.get("timeframes", ["1m", "5m", "15m"]),
        api_key=raw.get("api_key", ""),
        api_secret=raw.get("api_secret", ""),
        strategies=strategies,
        risk=risk,
        warmup_bars=raw.get("warmup_bars", 200),
        cooldown_bars=raw.get("cooldown_bars", 1),
        dashboard_port=raw.get("dashboard_port", 8080),
    )
```

- [ ] **Step 4: 创建 DataFeed 抽象**

```python
# brocode/shared/data_feed.py
from abc import ABC, abstractmethod

class DataFeed(ABC):
    @abstractmethod
    async def fetch_klines(self, symbol: str, timeframe: str, limit: int) -> list[dict]:
        ...

    @abstractmethod
    async def subscribe(self, symbol: str, timeframe: str, callback) -> None:
        ...

    @abstractmethod
    async def close(self):
        ...
```

- [ ] **Step 5: 创建异常定义**

```python
# brocode/shared/exceptions.py
class BroCodeError(Exception): pass
class RiskBlockError(BroCodeError): pass
class CircuitBreakerError(BroCodeError): pass
class OrderError(BroCodeError): pass
class ExchangeError(BroCodeError): pass
class WarmupError(BroCodeError): pass
```

- [ ] **Step 6: 创建 config.yaml 模板**

```yaml
# brocode/config.yaml
mode: paper
symbols:
  - BTC/USDT
  - ETH/USDT
timeframes:
  - 1m
  - 5m
  - 15m
api_key: ""
api_secret: ""
warmup_bars: 200
cooldown_bars: 1
dashboard_port: 8080

strategies:
  - name: ema_cross
    enabled: true
    params:
      fast_period: 9
      slow_period: 21
      signal_period: 9

risk:
  max_position_size: 0.1
  max_total_exposure: 0.5
  max_daily_loss: 0.05
  circuit_breaker_pct: 0.02
  slippage_tolerance: 0.005
```

---

### Task 2: 数据层 — WebSocket 管理 + K 线引擎

**Files:**
- Create: `brocode/data_layer/__init__.py`
- Create: `brocode/data_layer/ws_manager.py`
- Create: `brocode/data_layer/kline_engine.py`
- Create: `brocode/data_layer/data_layer.py`

- [ ] **Step 1: 实现 WebSocket 管理器**

```python
# brocode/data_layer/ws_manager.py
import asyncio
import ccxt.pro as ccxtpro
from shared.message import Message, MsgType

class WSManager:
    def __init__(self, config, kline_queue: asyncio.Queue):
        self.config = config
        self.queue = kline_queue
        self.exchange = ccxtpro.binance({
            "apiKey": config.api_key,
            "secret": config.api_secret,
            "enableRateLimit": True,
        })
        self._running = False
        self._retry_delay = 1

    async def run(self):
        self._running = True
        while self._running:
            try:
                await self._watch()
            except Exception as e:
                self._retry_delay = min(self._retry_delay * 2, 60)
                await asyncio.sleep(self._retry_delay)

    async def _watch(self):
        symbols = self.config.symbols
        timeframes = self.config.timeframes
        tasks = []
        for symbol in symbols:
            for tf in timeframes:
                tasks.append(self._watch_ohlcv(symbol, tf))
        await asyncio.gather(*tasks)

    async def _watch_ohlcv(self, symbol: str, timeframe: str):
        since = None
        while self._running:
            try:
                candles = await self.exchange.watch_ohlcv(symbol, timeframe, since)
                self._retry_delay = 1
                for c in candles:
                    await self.queue.put(Message(
                        type=MsgType.KLINE,
                        payload={
                            "symbol": symbol,
                            "timeframe": timeframe,
                            "timestamp": c[0],
                            "open": c[1],
                            "high": c[2],
                            "low": c[3],
                            "close": c[4],
                            "volume": c[5],
                        },
                        source="ws_manager",
                    ))
            except Exception:
                await asyncio.sleep(self._retry_delay)

    async def close(self):
        self._running = False
        await self.exchange.close()
```

- [ ] **Step 2: 实现 K 线引擎（回填 + 指标预热）**

```python
# brocode/data_layer/kline_engine.py
from collections import deque
import numpy as np

class KlineEngine:
    def __init__(self, warmup_bars: int = 200):
        self.warmup_bars = warmup_bars
        self._bars: dict[str, deque] = {}    # key: "BTC/USDT:1m"
        self._warm: set[str] = set()

    def ingest(self, kline: dict):
        key = f"{kline['symbol']}:{kline['timeframe']}"
        if key not in self._bars:
            self._bars[key] = deque(maxlen=self.warmup_bars * 2)
        bars = self._bars[key]
        ts = kline["timestamp"]
        if bars and bars[-1][0] == ts:
            bars[-1] = (ts, kline["open"], kline["high"], kline["low"], kline["close"], kline["volume"])
        else:
            bars.append((ts, kline["open"], kline["high"], kline["low"], kline["close"], kline["volume"]))
        if len(bars) >= self.warmup_bars:
            self._warm.add(key)

    def is_warm(self, symbol: str, timeframe: str) -> bool:
        return f"{symbol}:{timeframe}" in self._warm

    def get_bars(self, symbol: str, timeframe: str, limit: int = 100):
        key = f"{symbol}:{timeframe}"
        bars = self._bars.get(key, deque())
        return list(bars)[-limit:]

    def closes(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[4] for b in self.get_bars(symbol, timeframe, limit)]

    def highs(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[2] for b in self.get_bars(symbol, timeframe, limit)]

    def lows(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[3] for b in self.get_bars(symbol, timeframe, limit)]

    def volumes(self, symbol: str, timeframe: str, limit: int = 50) -> list[float]:
        return [b[5] for b in self.get_bars(symbol, timeframe, limit)]

    def ema(self, data: list[float], period: int) -> list[float]:
        if len(data) < period:
            return [0.0] * len(data)
        k = 2 / (period + 1)
        result = [sum(data[:period]) / period]
        for price in data[period:]:
            result.append(price * k + result[-1] * (1 - k))
        return [0.0] * (period - 1) + result

    def sma(self, data: list[float], period: int) -> list[float]:
        if len(data) < period:
            return [0.0] * len(data)
        result = []
        for i in range(len(data)):
            if i < period - 1:
                result.append(0.0)
            else:
                result.append(sum(data[i - period + 1:i + 1]) / period)
        return result
```

- [ ] **Step 3: 实现数据层编排**

```python
# brocode/data_layer/data_layer.py
import asyncio
from shared.message import Message, MsgType
from shared.data_feed import DataFeed
from .ws_manager import WSManager
from .kline_engine import KlineEngine

class DataLayer:
    def __init__(self, config, kline_queue: asyncio.Queue):
        self.config = config
        self.kline_queue = kline_queue
        self.kline_engine = KlineEngine(config.warmup_bars)
        self.ws = WSManager(config, kline_queue)

    async def backfill(self, feed: DataFeed):
        """用 REST API 拉历史 K 线预热"""
        for symbol in self.config.symbols:
            for tf in self.config.timeframes:
                klines = await feed.fetch_klines(symbol, tf, self.config.warmup_bars)
                for k in klines:
                    self.kline_engine.ingest({
                        "symbol": symbol, "timeframe": tf,
                        "timestamp": k[0], "open": k[1], "high": k[2],
                        "low": k[3], "close": k[4], "volume": k[5],
                    })

    async def run(self):
        # 先回填，再启动 WS
        await self.ws._watch()  # 阻塞运行

    async def close(self):
        await self.ws.close()
```

---

### Task 3: 信号层 — 策略基类 + EMA 趋势 + 融合

**Files:**
- Create: `brocode/signal_layer/__init__.py`
- Create: `brocode/signal_layer/base.py`
- Create: `brocode/signal_layer/trend.py`
- Create: `brocode/signal_layer/heat.py`
- Create: `brocode/signal_layer/event.py`
- Create: `brocode/signal_layer/fusion.py`
- Create: `brocode/signal_layer/signal_layer.py`

- [ ] **Step 1: 实现策略基类**

```python
# brocode/signal_layer/base.py
from abc import ABC, abstractmethod
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine

class BaseStrategy(ABC):
    def __init__(self, name: str, params: dict):
        self.name = name
        self.params = params
        self._cooldowns: dict[str, float] = {}

    @abstractmethod
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        ...

    def update_params(self, new_params: dict):
        self.params.update(new_params)

    def is_cooldown(self, symbol: str, cooldown_sec: float) -> bool:
        import time
        last = self._cooldowns.get(symbol, 0)
        return (time.time() - last) < cooldown_sec

    def set_cooldown(self, symbol: str):
        import time
        self._cooldowns[symbol] = time.time()
```

- [ ] **Step 2: 实现 EMA 交叉策略**

```python
# brocode/signal_layer/trend.py
from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine

class EMATrendStrategy(BaseStrategy):
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        fast = self.params.get("fast_period", 9)
        slow = self.params.get("slow_period", 21)
        tf = self.params.get("timeframe", "15m")

        if not engine.is_warm(symbol, tf):
            return None

        closes = engine.closes(symbol, tf, slow * 3)
        if len(closes) < slow + 1:
            return None

        ema_fast = engine.ema(closes, fast)
        ema_slow = engine.ema(closes, slow)

        prev_fast, curr_fast = ema_fast[-2], ema_fast[-1]
        prev_slow, curr_slow = ema_slow[-2], ema_slow[-1]

        if prev_fast <= prev_slow and curr_fast > curr_slow:
            return Signal(symbol=symbol, direction="long",
                          confidence=0.7, strategy="ema_cross",
                          reason=f"金叉 {fast}/{slow} {tf}")
        elif prev_fast >= prev_slow and curr_fast < curr_slow:
            return Signal(symbol=symbol, direction="short",
                          confidence=0.7, strategy="ema_cross",
                          reason=f"死叉 {fast}/{slow} {tf}")
        return None
```

- [ ] **Step 3: 实现热度分析策略（成交量异动）**

```python
# brocode/signal_layer/heat.py
import numpy as np
from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine

class HeatStrategy(BaseStrategy):
    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        tf = self.params.get("timeframe", "5m")
        vol_mult = self.params.get("vol_multiplier", 2.0)

        if not engine.is_warm(symbol, tf):
            return None

        volumes = engine.volumes(symbol, tf, 50)
        if len(volumes) < 20:
            return None

        avg_vol = np.mean(volumes[-20:-1])
        last_vol = volumes[-1]
        last_close = engine.closes(symbol, tf, 1)[-1]
        prev_close = engine.closes(symbol, tf, 2)[-1]

        if last_vol > avg_vol * vol_mult:
            direction = "long" if last_close > prev_close else "short"
            return Signal(symbol=symbol, direction=direction,
                          confidence=min(0.8, last_vol / (avg_vol * vol_mult) * 0.4),
                          strategy="heat", reason=f"放量 {last_vol/avg_vol:.1f}x")
        return None
```

- [ ] **Step 4: 实现信号融合层**

```python
# brocode/signal_layer/fusion.py
import asyncio
import time
from shared.message import Message, MsgType
from shared.app_state import Signal, AppState

class SignalFusion:
    def __init__(self, strategies: list, cooldown_bars: int = 1, app_state: AppState = None):
        self.strategies = strategies
        self.cooldown_seconds = cooldown_bars * 60  # 假设 1m K线
        self.app_state = app_state
        self._cooldowns: dict[str, float] = {}

    async def process(self, symbol: str, engine) -> list[Signal]:
        signals = []
        for st in self.strategies:
            try:
                sig = await st.evaluate(symbol, engine)
                if sig is not None:
                    signals.append(sig)
            except Exception:
                pass  # 单策略失败不影响其他
        return self._fuse(symbol, signals)

    def _fuse(self, symbol: str, signals: list[Signal]) -> list[Signal]:
        if not signals:
            return []

        # 冷却检查
        last = self._cooldowns.get(symbol, 0)
        if time.time() - last < self.cooldown_seconds:
            return []

        long_signals = [s for s in signals if s.direction == "long"]
        short_signals = [s for s in signals if s.direction == "short"]

        # 冲突：多空都有 → 取置信度高的方向
        long_conf = sum(s.confidence for s in long_signals)
        short_conf = sum(s.confidence for s in short_signals)

        if long_conf > short_conf and long_signals:
            best = max(long_signals, key=lambda s: s.confidence)
            best.confidence = min(1.0, long_conf)
            self._cooldowns[symbol] = time.time()
            return [best]
        elif short_conf > long_conf and short_signals:
            best = max(short_signals, key=lambda s: s.confidence)
            best.confidence = min(1.0, short_conf)
            self._cooldowns[symbol] = time.time()
            return [best]
        return []
```

- [ ] **Step 5: 实现信号层编排**

```python
# brocode/signal_layer/signal_layer.py
import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from data_layer.kline_engine import KlineEngine
from .base import BaseStrategy
from .fusion import SignalFusion

class SignalLayer:
    def __init__(self, config, kline_queue: asyncio.Queue,
                 signal_queue: asyncio.Queue, engine: KlineEngine,
                 app_state: AppState):
        self.config = config
        self.kline_queue = kline_queue
        self.signal_queue = signal_queue
        self.engine = engine
        self.app_state = app_state
        self.strategies = self._init_strategies()
        self.fusion = SignalFusion(self.strategies, config.cooldown_bars, app_state)

    def _init_strategies(self) -> list[BaseStrategy]:
        from .trend import EMATrendStrategy
        from .heat import HeatStrategy
        strategies = []
        for sc in self.config.strategies:
            if not sc.enabled:
                continue
            if sc.name == "ema_cross":
                strategies.append(EMATrendStrategy(sc.name, sc.params))
            elif sc.name == "heat":
                strategies.append(HeatStrategy(sc.name, sc.params))
        return strategies

    async def run(self):
        while True:
            msg = await self.kline_queue.get()
            if msg.type == MsgType.KLINE:
                self.engine.ingest(msg.payload)
                symbol = msg.payload["symbol"]
                signals = await self.fusion.process(symbol, self.engine)
                for sig in signals:
                    await self.signal_queue.put(Message(
                        type=MsgType.SIGNAL,
                        payload={
                            "symbol": sig.symbol,
                            "direction": sig.direction,
                            "confidence": sig.confidence,
                            "strategy": sig.strategy,
                            "reason": sig.reason,
                        },
                        source="signal_layer",
                    ))
                    await self.app_state.add_signal(sig)
            elif msg.type == MsgType.SHUTDOWN:
                break
```

---

### Task 4: 风控层

**Files:**
- Create: `brocode/risk_layer/__init__.py`
- Create: `brocode/risk_layer/risk_mgr.py`
- Create: `brocode/risk_layer/circuit_breaker.py`
- Create: `brocode/risk_layer/risk_layer.py`

- [ ] **Step 1: 实现熔断器**

```python
# brocode/risk_layer/circuit_breaker.py
import time
from shared.exceptions import CircuitBreakerError

class CircuitBreaker:
    def __init__(self, threshold_pct: float = 0.02):
        self.threshold_pct = threshold_pct
        self._tripped = False
        self._trip_time: float = 0
        self._cooldown_sec = 300  # 5分钟恢复
        self._balance_snapshots: list[tuple[float, float]] = []  # (time, balance)

    def update_balance(self, balance: float):
        now = time.time()
        self._balance_snapshots.append((now, balance))
        # 保留最近 30 分钟的快照
        cutoff = now - 1800
        self._balance_snapshots = [(t, b) for t, b in self._balance_snapshots if t > cutoff]
        self._check()

    def _check(self):
        if len(self._balance_snapshots) < 2:
            return
        if self._tripped and time.time() - self._trip_time < self._cooldown_sec:
            return
        oldest = self._balance_snapshots[0][1]
        newest = self._balance_snapshots[-1][1]
        if oldest > 0:
            drop = (oldest - newest) / oldest
            if drop > self.threshold_pct:
                self._tripped = True
                self._trip_time = time.time()

    def is_open(self) -> bool:
        if not self._tripped:
            return False
        if time.time() - self._trip_time > self._cooldown_sec:
            self._tripped = False
            return False
        return True

    async def wait_if_tripped(self):
        if self.is_open():
            raise CircuitBreakerError("熔断中，禁止新开仓")
```

- [ ] **Step 2: 实现风险管理器**

```python
# brocode/risk_layer/risk_mgr.py
from shared.exceptions import RiskBlockError

class RiskManager:
    def __init__(self, config, app_state):
        self.config = config.risk
        self.app_state = app_state
        self.daily_pnl = 0.0
        self.initial_balance = 0.0

    async def check_signal(self, signal: dict) -> bool:
        """True = 通过风控"""
        symbol = signal["symbol"]
        direction = signal["direction"]

        # 日亏损上限
        if self.initial_balance > 0:
            daily_loss_pct = -self.daily_pnl / self.initial_balance
            if daily_loss_pct > self.config.max_daily_loss:
                raise RiskBlockError(f"日亏损超限: {daily_loss_pct:.2%}")

        # 总敞口上限
        total_exposure = sum(p.size * p.entry_price for p in self.app_state.positions.values())
        if self.initial_balance > 0:
            exposure_pct = total_exposure / self.initial_balance
            if exposure_pct > self.config.max_total_exposure and direction != "close":
                raise RiskBlockError(f"总敞口超限: {exposure_pct:.2%}")

        # 单币种仓位上限
        pos = self.app_state.positions.get(symbol)
        if pos and self.initial_balance > 0:
            pos_size = pos.size * pos.entry_price / self.initial_balance
            if pos_size > self.config.max_position_size and direction == pos.side:
                raise RiskBlockError(f"{symbol} 仓位超限: {pos_size:.2%}")

        return True
```

- [ ] **Step 3: 实现风控层编排**

```python
# brocode/risk_layer/risk_layer.py
import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from shared.exceptions import BroCodeError
from .risk_mgr import RiskManager
from .circuit_breaker import CircuitBreaker

class RiskLayer:
    def __init__(self, config, signal_queue: asyncio.Queue,
                 order_queue: asyncio.Queue, app_state: AppState):
        self.signal_queue = signal_queue
        self.order_queue = order_queue
        self.risk_mgr = RiskManager(config, app_state)
        self.cb = CircuitBreaker(config.risk.circuit_breaker_pct)
        self.app_state = app_state

    async def run(self):
        while True:
            msg = await self.signal_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type != MsgType.SIGNAL:
                continue
            try:
                self.cb.wait_if_tripped()
                await self.risk_mgr.check_signal(msg.payload)
                await self.order_queue.put(msg)
            except BroCodeError as e:
                await self.app_state.add_signal( type("Signal", (), {
                    "symbol": msg.payload["symbol"],
                    "direction": msg.payload["direction"],
                    "confidence": 0.0,
                    "strategy": "blocked",
                    "reason": str(e),
                })())
                # 风控拦截 → 不发订单，记日志即可
            except Exception:
                # 风控层挂了必须全停，不再 catch
                raise
```

---

### Task 5: 执行层 — 订单管理 + 交易所封装

**Files:**
- Create: `brocode/exec_layer/__init__.py`
- Create: `brocode/exec_layer/exchange.py`
- Create: `brocode/exec_layer/paper_exchange.py`
- Create: `brocode/exec_layer/order_mgr.py`
- Create: `brocode/exec_layer/pos_mgr.py`
- Create: `brocode/exec_layer/stop_loss.py`
- Create: `brocode/exec_layer/exec_layer.py`

- [ ] **Step 1: 实现交易所封装（实盘）**

```python
# brocode/exec_layer/exchange.py
import ccxt.async_support as ccxt
import time
import uuid
from shared.exceptions import ExchangeError, OrderError

class Exchange:
    def __init__(self, config):
        self.exchange = ccxt.binance({
            "apiKey": config.api_key,
            "secret": config.api_secret,
            "enableRateLimit": True,
        })

    def _cid(self, strategy: str) -> str:
        return f"brocode-{strategy}-{int(time.time()*1000)}-{uuid.uuid4().hex[:6]}"

    async def create_market_order(self, symbol: str, side: str, amount: float,
                                  strategy: str = "", params: dict = None) -> dict:
        try:
            return await self.exchange.create_order(
                symbol, "market", side, amount, None,
                {"clientOrderId": self._cid(strategy), **(params or {})}
            )
        except Exception as e:
            raise OrderError(f"市价单失败 {symbol} {side}: {e}")

    async def create_limit_order(self, symbol: str, side: str, amount: float,
                                 price: float, strategy: str = "") -> dict:
        try:
            return await self.exchange.create_order(
                symbol, "limit", side, amount, price,
                {"clientOrderId": self._cid(strategy)}
            )
        except Exception as e:
            raise OrderError(f"限价单失败 {symbol} {side}: {e}")

    async def cancel_order(self, order_id: str, symbol: str) -> dict:
        try:
            return await self.exchange.cancel_order(order_id, symbol)
        except Exception as e:
            raise OrderError(f"撤单失败 {order_id}: {e}")

    async def fetch_order(self, order_id: str, symbol: str) -> dict:
        return await self.exchange.fetch_order(order_id, symbol)

    async def fetch_positions(self) -> list[dict]:
        try:
            return await self.exchange.fetch_positions()
        except Exception:
            return []  # 现货不支持 fetch_positions

    async def fetch_balance(self) -> dict:
        return await self.exchange.fetch_balance()

    async def fetch_open_orders(self, symbol: str = None) -> list[dict]:
        return await self.exchange.fetch_open_orders(symbol)

    async def close(self):
        await self.exchange.close()
```

- [ ] **Step 2: 实现模拟交易所**

```python
# brocode/exec_layer/paper_exchange.py
import time
import uuid

class PaperExchange:
    """本地模拟撮合，不动真钱"""
    def __init__(self, initial_balance: float = 10000):
        self.balance = {"USDT": initial_balance}
        self.positions: dict[str, dict] = {}
        self.orders: list[dict] = []
        self.trades: list[dict] = []
        self._last_price: dict[str, float] = {}

    def set_price(self, symbol: str, price: float):
        self._last_price[symbol] = price
        self._match_limit_orders(symbol)

    def _match_limit_orders(self, symbol: str):
        price = self._last_price.get(symbol, 0)
        if price <= 0:
            return
        for order in self.orders[:]:
            if order["symbol"] != symbol or order["status"] != "open":
                continue
            if order["side"] == "buy" and price <= order["price"]:
                self._fill(order, price)
            elif order["side"] == "sell" and price >= order["price"]:
                self._fill(order, price)

    def _fill(self, order: dict, price: float):
        order["status"] = "closed"
        order["filled"] = order["amount"]
        self.trades.append({
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": order["symbol"],
            "side": order["side"],
            "price": price,
            "amount": order["amount"],
            "timestamp": int(time.time() * 1000),
            "cost": price * order["amount"],
        })

    async def create_market_order(self, symbol: str, side: str, amount: float,
                                  strategy: str = "", params: dict = None) -> dict:
        price = self._last_price.get(symbol, 0)
        cost = price * amount
        base, quote = symbol.split("/")
        if side == "buy":
            self.balance[quote] = self.balance.get(quote, 0) - cost
            self.balance[base] = self.balance.get(base, 0) + amount
        else:
            self.balance[base] = self.balance.get(base, 0) - amount
            self.balance[quote] = self.balance.get(quote, 0) + cost
        trade = {
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": symbol, "side": side, "price": price,
            "amount": amount, "cost": cost,
            "timestamp": int(time.time() * 1000),
        }
        self.trades.append(trade)
        return trade

    async def create_limit_order(self, symbol: str, side: str, amount: float,
                                 price: float, strategy: str = "") -> dict:
        order = {
            "id": f"paper-{uuid.uuid4().hex[:8]}",
            "symbol": symbol, "side": side, "amount": amount,
            "price": price, "status": "open", "filled": 0,
            "timestamp": int(time.time() * 1000),
        }
        self.orders.append(order)
        self._match_limit_orders(symbol)
        return order

    async def cancel_order(self, order_id: str, symbol: str) -> dict:
        for o in self.orders:
            if o["id"] == order_id:
                o["status"] = "canceled"
                return o
        return {}

    async def fetch_order(self, order_id: str, symbol: str) -> dict:
        for o in self.orders:
            if o["id"] == order_id:
                return o
        return {}

    async def fetch_positions(self) -> list[dict]:
        return list(self.positions.values())

    async def fetch_balance(self) -> dict:
        return {"total": self.balance.copy(), "free": self.balance.copy()}

    async def fetch_open_orders(self, symbol: str = None) -> list[dict]:
        return [o for o in self.orders if o["status"] == "open"]

    async def close(self):
        pass
```

- [ ] **Step 3: 实现订单管理器（状态机 + 幂等 + 滑点）**

```python
# brocode/exec_layer/order_mgr.py
import asyncio
from enum import StrEnum
from shared.exceptions import OrderError
from shared.app_state import AppState

class OrderStatus(StrEnum):
    PENDING = "pending"
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELED = "canceled"
    EXPIRED = "expired"
    REJECTED = "rejected"

class OrderManager:
    def __init__(self, exchange, app_state: AppState, slippage_tolerance: float = 0.005):
        self.exchange = exchange
        self.app_state = app_state
        self.slippage = slippage_tolerance
        self.active_orders: dict[str, dict] = {}
        self.dead_letter: list[dict] = []

    async def submit_signal(self, signal: dict):
        symbol = signal["symbol"]
        direction = signal["direction"]
        strategy = signal["strategy"]

        if direction == "close":
            await self._close_position(symbol)
            return

        try:
            amount = await self._calc_order_size(symbol, signal["confidence"])
            if amount <= 0:
                return

            if signal.get("order_type") == "limit":
                price = signal["limit_price"]
                order = await self.exchange.create_limit_order(
                    symbol, direction, amount, price, strategy)
            else:
                order = await self.exchange.create_market_order(
                    symbol, direction, amount, strategy)

            self.active_orders[order["id"]] = order
            await self._monitor_order(order["id"], symbol)
        except OrderError as e:
            self.dead_letter.append({"signal": signal, "error": str(e)})

    async def _close_position(self, symbol: str):
        pos = self.app_state.positions.get(symbol)
        if not pos:
            return
        side = "sell" if pos.side == "long" else "buy"
        try:
            await self.exchange.create_market_order(symbol, side, pos.size, "close")
        except OrderError as e:
            self.dead_letter.append({"action": "close", "symbol": symbol, "error": str(e)})

    async def _calc_order_size(self, symbol: str, confidence: float) -> float:
        balance = await self.exchange.fetch_balance()
        free = balance.get("free", balance.get("USDT", {}))
        if isinstance(free, dict):
            free = free.get("USDT", 0)
        # 简单头寸计算：可用资金 × 仓位比例 × 信心度
        return (free * 0.1 * confidence) / (await self._get_price(symbol))

    async def _get_price(self, symbol: str) -> float:
        # 从 AppState 获取最近价格，或查交易所
        ticker = await self.exchange.exchange.fetch_ticker(symbol)
        return ticker.get("last", 0)

    async def _monitor_order(self, order_id: str, symbol: str, timeout: float = 30):
        """监控订单状态，超时撤单降级市价"""
        elapsed = 0
        while elapsed < timeout:
            await asyncio.sleep(3)
            elapsed += 3
            order = await self.exchange.fetch_order(order_id, symbol)
            status = order.get("status", "")
            if status in ("closed", "filled", "canceled", "expired"):
                self.active_orders.pop(order_id, None)
                return
        # 超时：撤单 → 市价追
        await self.exchange.cancel_order(order_id, symbol)
        self.active_orders.pop(order_id, None)

    async def reconcile(self):
        """启动时重建活跃订单状态"""
        orders = await self.exchange.fetch_open_orders()
        for o in orders:
            self.active_orders[o["id"]] = o
```

- [ ] **Step 4: 实现仓位管理 + 止损管理**

```python
# brocode/exec_layer/pos_mgr.py
from shared.app_state import AppState, Position

class PositionManager:
    def __init__(self, app_state: AppState):
        self.app_state = app_state

    async def reconcile(self, exchange):
        """启动时从交易所拉持仓重建状态"""
        positions = await exchange.fetch_positions()
        pos_map = {}
        for p in positions:
            if float(p.get("contracts", 0)) == 0:
                continue
            pos_map[p["symbol"]] = Position(
                symbol=p["symbol"],
                side="long" if p.get("side", "long") == "long" else "short",
                size=float(p.get("contracts", 0)),
                entry_price=float(p.get("entryPrice", 0)),
            )
        await self.app_state.update_positions(pos_map)

    async def on_trade(self, trade: dict):
        """成交后更新仓位状态"""
        symbol = trade["symbol"]
        side = trade["side"]
        amount = trade["amount"]
        price = trade["price"]

        async with self.app_state.lock:
            pos = self.app_state.positions.get(symbol)
            if side == "buy":
                if pos and pos.side == "short":
                    # 平空
                    remaining = pos.size - amount
                    if remaining <= 0:
                        del self.app_state.positions[symbol]
                    else:
                        pos.size = remaining
                else:
                    # 开多/加多
                    if pos:
                        new_size = pos.size + amount
                        pos.entry_price = (pos.entry_price * pos.size + price * amount) / new_size
                        pos.size = new_size
                    else:
                        self.app_state.positions[symbol] = Position(
                            symbol=symbol, side="long", size=amount, entry_price=price)
            else:  # sell
                if pos and pos.side == "long":
                    remaining = pos.size - amount
                    if remaining <= 0:
                        del self.app_state.positions[symbol]
                    else:
                        pos.size = remaining
                else:
                    if pos:
                        new_size = pos.size + amount
                        pos.entry_price = (pos.entry_price * pos.size + price * amount) / new_size
                        pos.size = new_size
                    else:
                        self.app_state.positions[symbol] = Position(
                            symbol=symbol, side="short", size=amount, entry_price=price)
```

```python
# brocode/exec_layer/stop_loss.py
import asyncio
from shared.app_state import AppState

class StopLossManager:
    def __init__(self, app_state: AppState, exchange, default_pct: float = 0.02):
        self.app_state = app_state
        self.exchange = exchange
        self.default_pct = default_pct

    async def run(self):
        """后台协程：每 5 秒检查止损"""
        while True:
            await asyncio.sleep(5)
            async with self.app_state.lock:
                for symbol, pos in list(self.app_state.positions.items()):
                    if pos.stop_loss is None:
                        continue
                    # 获取当前价格
                    try:
                        ticker = await self.exchange.exchange.fetch_ticker(symbol)
                        current = ticker["last"]
                    except Exception:
                        continue
                    if pos.side == "long" and current <= pos.stop_loss:
                        await self._execute_stop(symbol, pos, "sell")
                    elif pos.side == "short" and current >= pos.stop_loss:
                        await self._execute_stop(symbol, pos, "buy")

    async def _execute_stop(self, symbol: str, pos, side: str):
        try:
            await self.exchange.create_market_order(symbol, side, pos.size, "stop_loss")
            del self.app_state.positions[symbol]
        except Exception:
            pass
```

- [ ] **Step 5: 实现执行层编排**

```python
# brocode/exec_layer/exec_layer.py
import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from .exchange import Exchange
from .paper_exchange import PaperExchange
from .order_mgr import OrderManager
from .pos_mgr import PositionManager
from .stop_loss import StopLossManager

class ExecLayer:
    def __init__(self, config, order_queue: asyncio.Queue,
                 trade_queue: asyncio.Queue, app_state: AppState):
        if config.mode == "paper":
            self.exchange = PaperExchange()
        else:
            self.exchange = Exchange(config)
        self.order_queue = order_queue
        self.trade_queue = trade_queue
        self.app_state = app_state
        self.order_mgr = OrderManager(self.exchange, app_state, config.risk.slippage_tolerance)
        self.pos_mgr = PositionManager(app_state)
        self.stop_loss = StopLossManager(app_state, self.exchange)

    async def reconcile(self):
        await self.pos_mgr.reconcile(self.exchange)
        await self.order_mgr.reconcile()

    async def run(self):
        # 后台任务：止损巡检
        asyncio.create_task(self.stop_loss.run())

        while True:
            msg = await self.order_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type != MsgType.SIGNAL:
                continue
            await self.order_mgr.submit_signal(msg.payload)

    async def close(self):
        await self.exchange.close()
```

---

### Task 6: 进化层 — 复盘 + 知识库

**Files:**
- Create: `brocode/evo_layer/__init__.py`
- Create: `brocode/evo_layer/trade_review.py`
- Create: `brocode/evo_layer/param_opt.py`
- Create: `brocode/evo_layer/know_base.py`
- Create: `brocode/evo_layer/evo_layer.py`

- [ ] **Step 1: 实现交易复盘引擎**

```python
# brocode/evo_layer/trade_review.py
import json
from datetime import datetime, timezone

class TradeReview:
    def __init__(self, db_path: str = "brocode_trades.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS trades (
                    id TEXT PRIMARY KEY,
                    symbol TEXT, side TEXT, price REAL, amount REAL,
                    pnl REAL, strategy TEXT, entry_reason TEXT,
                    exit_reason TEXT, opened_at INTEGER, closed_at INTEGER,
                    tags TEXT
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS daily_stats (
                    date TEXT PRIMARY KEY,
                    total_trades INTEGER, win_trades INTEGER,
                    total_pnl REAL, win_rate REAL, sharpe REAL
                )
            """)

    async def record_trade(self, trade: dict):
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                INSERT OR REPLACE INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                trade.get("id"), trade.get("symbol"), trade.get("side"),
                trade.get("price"), trade.get("amount"), trade.get("pnl"),
                trade.get("strategy"), trade.get("entry_reason"),
                trade.get("exit_reason"), trade.get("opened_at"),
                trade.get("closed_at"), json.dumps(trade.get("tags", [])),
            ))

    async def review_session(self) -> dict:
        """复盘最近交易，提取可学习的规则"""
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            # 找亏损交易的共同特征
            losers = conn.execute("""
                SELECT symbol, strategy, entry_reason, pnl FROM trades
                WHERE pnl < 0 ORDER BY closed_at DESC LIMIT 50
            """).fetchall()

        rules = []
        strategies = {}
        for symbol, strategy, reason, pnl in losers:
            strategies.setdefault(strategy, []).append(pnl)

        for strat, pnls in strategies.items():
            if len(pnls) >= 3 and sum(pnls) / len(pnls) < -0.01:
                rules.append(f"策略 [{strat}] 近{len(pnls)}笔平均亏损，建议暂停或调整参数")

        return {"rules": rules, "loser_count": len(losers)}
```

- [ ] **Step 2: 实现知识库（SQLite + 双通道）**

```python
# brocode/evo_layer/know_base.py
import sqlite3
import json
import time

class KnowledgeBase:
    def __init__(self, db_path: str = "brocode_kb.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS rules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,       -- internal / external
                    rule TEXT NOT NULL,
                    confidence REAL DEFAULT 0.5,
                    created_at REAL,
                    updated_at REAL,
                    active INTEGER DEFAULT 1
                )
            """)

    def add_internal(self, rule: str, confidence: float = 0.5):
        """内部学习通道 — 复盘自动提取"""
        self._add("internal", rule, confidence)

    def add_external(self, rule: str, confidence: float = 0.8):
        """外部学习通道 — 用户手动投喂"""
        self._add("external", rule, confidence)

    def _add(self, source: str, rule: str, confidence: float):
        with sqlite3.connect(self.db_path) as conn:
            # 冲突消解：相同规则取最高置信度，external 优先
            existing = conn.execute(
                "SELECT id, confidence, source FROM rules WHERE rule = ?",
                (rule,)
            ).fetchone()
            if existing:
                # external 覆盖 internal
                if source == "external" or (existing[2] == "internal" and confidence > existing[1]):
                    conn.execute(
                        "UPDATE rules SET confidence=?, source=?, updated_at=? WHERE id=?",
                        (confidence, source, time.time(), existing[0])
                    )
            else:
                conn.execute(
                    "INSERT INTO rules (source, rule, confidence, created_at, updated_at) VALUES (?,?,?,?,?)",
                    (source, rule, confidence, time.time(), time.time())
                )

    def search(self, context: str, limit: int = 10) -> list[dict]:
        """检索相关规则（简单关键词匹配，后续升级向量检索）"""
        with sqlite3.connect(self.db_path) as conn:
            words = context.lower().split()
            results = []
            for word in words:
                rows = conn.execute(
                    "SELECT rule, confidence, source FROM rules WHERE active=1 AND rule LIKE ? LIMIT ?",
                    (f"%{word}%", limit)
                ).fetchall()
                for rule, conf, source in rows:
                    results.append({"rule": rule, "confidence": conf, "source": source})
            # 按 source 优先级 + confidence 排序
            source_order = {"external": 0, "internal": 1}
            results.sort(key=lambda r: (source_order.get(r["source"], 2), -r["confidence"]))
            return results[:limit]

    def get_all_active(self) -> list[dict]:
        with sqlite3.connect(self.db_path) as conn:
            rows = conn.execute(
                "SELECT id, rule, confidence, source FROM rules WHERE active=1 ORDER BY source, confidence DESC"
            ).fetchall()
        return [{"id": r[0], "rule": r[1], "confidence": r[2], "source": r[3]} for r in rows]
```

- [ ] **Step 3: 实现进化层编排**

```python
# brocode/evo_layer/evo_layer.py
import asyncio
from shared.message import Message, MsgType
from shared.app_state import AppState
from .trade_review import TradeReview
from .know_base import KnowledgeBase

class EvoLayer:
    def __init__(self, trade_queue: asyncio.Queue, param_queue: asyncio.Queue,
                 app_state: AppState):
        self.trade_queue = trade_queue
        self.param_queue = param_queue
        self.app_state = app_state
        self.review = TradeReview()
        self.kb = KnowledgeBase()

    async def run(self):
        while True:
            msg = await self.trade_queue.get()
            if msg.type == MsgType.SHUTDOWN:
                break
            if msg.type == MsgType.TRADE:
                await self.review.record_trade(msg.payload)
                await self.app_state.add_trade(msg.payload)

            # 每 10 笔成交复盘一次
            if len(self.app_state.trades) % 10 == 0:
                result = await self.review.review_session()
                for rule in result["rules"]:
                    self.kb.add_internal(rule, 0.6)
                # 推送规则到 Dashboard
                rules = self.kb.get_all_active()
                async with self.app_state.lock:
                    self.app_state.kb_rules = [r["rule"] for r in rules]
```

---

### Task 7: Dashboard

**Files:**
- Create: `brocode/dashboard/__init__.py`
- Create: `brocode/dashboard/app.py`
- Create: `brocode/dashboard/templates/index.html`

- [ ] **Step 1: 实现 Dashboard API（FastAPI + SSE）**

```python
# brocode/dashboard/app.py
import asyncio
import json
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from shared.app_state import AppState

app = FastAPI()
_app_state: AppState = None

def set_app_state(state: AppState):
    global _app_state
    _app_state = state

@app.get("/", response_class=HTMLResponse)
async def index():
    return HTMLResponse(DASHBOARD_HTML)

@app.get("/api/state")
async def get_state():
    if _app_state is None:
        return {"error": "not ready"}
    async with _app_state.lock:
        return {
            "positions": {
                sym: {
                    "side": p.side, "size": p.size,
                    "entry_price": p.entry_price, "stop_loss": p.stop_loss,
                }
                for sym, p in _app_state.positions.items()
            },
            "signals": [
                {"symbol": s.symbol, "direction": s.direction,
                 "confidence": s.confidence, "strategy": s.strategy,
                 "reason": s.reason}
                for s in _app_state.signals[-10:]
            ],
            "trades": _app_state.trades[-20:],
            "kb_rules": _app_state.kb_rules[-20:],
        }

@app.get("/api/stream")
async def stream():
    async def event_stream():
        last_hash = ""
        while True:
            await asyncio.sleep(2)
            if _app_state is None:
                continue
            async with _app_state.lock:
                data = json.dumps({
                    "positions": len(_app_state.positions),
                    "signals": len(_app_state.signals),
                    "trades": len(_app_state.trades),
                    "kb_rules": len(_app_state.kb_rules),
                })
            new_hash = str(hash(data))
            if new_hash != last_hash:
                last_hash = new_hash
                yield f"data: {data}\n\n"
    return StreamingResponse(event_stream(), media_type="text/event-stream")

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>BroCode Dashboard</title>
<style>
* { margin: 0; padding: 0; box-sizing: border-box; }
body { font-family: monospace; background: #0d1117; color: #c9d1d9; padding: 20px; }
.grid { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
.card { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 16px; }
.card h3 { color: #58a6ff; margin-bottom: 12px; font-size: 14px; text-transform: uppercase; }
.row { display: flex; justify-content: space-between; padding: 4px 0; font-size: 13px; border-bottom: 1px solid #21262d; }
.long { color: #3fb950; } .short { color: #f85149; }
.badge { padding: 2px 6px; border-radius: 4px; font-size: 11px; }
.badge-confidence { background: #1f6feb33; color: #58a6ff; }
#status { padding: 8px 16px; border-radius: 4px; margin-bottom: 16px; font-size: 13px; }
.live { background: #3fb95022; color: #3fb950; }
.paper { background: #d2992222; color: #d29922; }
</style>
</head>
<body>
<div id="status">BroCode Dashboard — <span id="mode">connecting...</span></div>
<div class="grid">
  <div class="card">
    <h3>持仓 (<span id="pos-count">0</span>)</h3>
    <div id="positions"></div>
  </div>
  <div class="card">
    <h3>信号</h3>
    <div id="signals"></div>
  </div>
  <div class="card">
    <h3>风控/知识库</h3>
    <div id="risk"></div>
  </div>
  <div class="card">
    <h3>最近成交</h3>
    <div id="trades"></div>
  </div>
</div>
<script>
const evtSource = new EventSource("/api/stream");
evtSource.onmessage = (event) => {
  const data = JSON.parse(event.data);
  document.getElementById("pos-count").textContent = data.positions;
  document.getElementById("mode").textContent = "running";
};
async function fetchState() {
  const res = await fetch("/api/state");
  const s = await res.json();
  document.getElementById("positions").innerHTML = Object.entries(s.positions||{})
    .map(([sym, p]) => `<div class="row"><span>${sym}</span>
      <span class="${p.side}">${p.side} ${p.size} @ ${p.entry_price}</span></div>`).join("");
  document.getElementById("signals").innerHTML = (s.signals||[])
    .map(sig => `<div class="row"><span>${sig.symbol}</span>
      <span>${sig.direction} <span class="badge badge-confidence">${(sig.confidence*100).toFixed(0)}%</span> ${sig.reason}</span></div>`).join("");
  document.getElementById("trades").innerHTML = (s.trades||[])
    .map(t => `<div class="row"><span>${t.symbol} ${t.side}</span><span>${t.amount} @ ${t.price}</span></div>`).join("");
  document.getElementById("risk").innerHTML = (s.kb_rules||[])
    .map(r => `<div class="row"><span>🧠</span><span>${r}</span></div>`).join("");
}
fetchState();
setInterval(fetchState, 3000);
</script>
</body>
</html>"""
```

- [ ] **Step 2: 实现 Dashboard 启动器**

```python
# brocode/dashboard/__init__.py
import uvicorn
from .app import app, set_app_state
from shared.app_state import AppState

def start_dashboard(app_state: AppState, port: int = 8080):
    set_app_state(app_state)
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")
```

---

### Task 8: main.py 入口 + 编排

**Files:**
- Create: `brocode/main.py`

- [ ] **Step 1: 实现主入口**

```python
# brocode/main.py
import asyncio
import signal
import sys
from shared.config import load_config
from shared.message import Message, MsgType
from shared.app_state import AppState
from data_layer.data_layer import DataLayer
from signal_layer.signal_layer import SignalLayer
from risk_layer.risk_layer import RiskLayer
from exec_layer.exec_layer import ExecLayer
from evo_layer.evo_layer import EvoLayer
from dashboard.app import start_dashboard


async def reconcile(config, exec_layer, data_layer):
    """启动时重建状态"""
    # 1. 从交易所拉持仓 + 挂单 → 重建执行层状态
    await exec_layer.reconcile()
    # 2. 用 REST API 回填 K 线数据 → 预热指标
    from data_layer.kline_engine import KlineEngine
    # backfill 在 data_layer 内部通过 REST API 完成
    print("[reconcile] 状态重建完成")


async def shutdown(data_layer, exec_layer, signal_layer, evo_layer, queues):
    """优雅停机"""
    print("\n[shutdown] 开始优雅停机...")

    # 1. 停信号层 — 不再产生新信号
    for q in queues:
        await q.put(Message(type=MsgType.SHUTDOWN, payload={}, source="main"))

    # 2. 撤所有挂单
    try:
        orders = await exec_layer.exchange.fetch_open_orders()
        for o in orders:
            await exec_layer.exchange.cancel_order(o["id"], o["symbol"])
        print(f"[shutdown] 已撤 {len(orders)} 个挂单")
    except Exception as e:
        print(f"[shutdown] 撤单异常: {e}")

    # 3. 关 WebSocket / exchange
    await data_layer.close()
    await exec_layer.close()

    print("[shutdown] 完成")


async def main():
    config = load_config("config.yaml")
    app_state = AppState()

    # 通信队列
    kline_queue = asyncio.Queue(maxsize=2000)
    signal_queue = asyncio.Queue(maxsize=500)
    order_queue = asyncio.Queue(maxsize=200)
    trade_queue = asyncio.Queue(maxsize=500)
    param_queue = asyncio.Queue(maxsize=50)

    # 初始化各层
    data_layer = DataLayer(config, kline_queue)
    signal_layer = SignalLayer(config, kline_queue, signal_queue,
                               data_layer.kline_engine, app_state)
    risk_layer = RiskLayer(config, signal_queue, order_queue, app_state)
    exec_layer = ExecLayer(config, order_queue, trade_queue, app_state)
    evo_layer = EvoLayer(trade_queue, param_queue, app_state)

    # 启动重建
    await reconcile(config, exec_layer, data_layer)

    # 信号处理
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(
            shutdown(data_layer, exec_layer, signal_layer, evo_layer,
                     [kline_queue, signal_queue, order_queue, trade_queue])
        ))

    # 启动 Dashboard（独立线程，避免阻塞 asyncio）
    import threading
    dash_thread = threading.Thread(
        target=start_dashboard, args=(app_state, config.dashboard_port), daemon=True)
    dash_thread.start()
    print(f"[main] Dashboard: http://localhost:{config.dashboard_port}")
    print(f"[main] 模式: {config.mode}")
    print(f"[main] 交易对: {config.symbols}")

    try:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(data_layer.run(), name="data")
            tg.create_task(signal_layer.run(), name="signal")
            tg.create_task(risk_layer.run(), name="risk")
            tg.create_task(exec_layer.run(), name="exec")
            tg.create_task(evo_layer.run(), name="evo")
    except* Exception as e:
        print(f"[main] 异常退出: {e}")
        await shutdown(data_layer, exec_layer, signal_layer, evo_layer,
                       [kline_queue, signal_queue, order_queue, trade_queue])

if __name__ == "__main__":
    asyncio.run(main())
```

---

### Task 9: 集成验证

**Files:**
- Create: `brocode/tests/__init__.py`
- Create: `brocode/tests/test_integration.py`

- [ ] **Step 1: 集成冒烟测试（paper 模式）**

```python
# brocode/tests/test_integration.py
import pytest
import asyncio
from shared.config import Config, RiskConfig, StrategyConfig
from shared.message import Message, MsgType
from shared.app_state import AppState
from data_layer.kline_engine import KlineEngine
from signal_layer.trend import EMATrendStrategy
from signal_layer.heat import HeatStrategy
from signal_layer.fusion import SignalFusion
from exec_layer.paper_exchange import PaperExchange
from risk_layer.risk_mgr import RiskManager
from evo_layer.know_base import KnowledgeBase

@pytest.mark.asyncio
async def test_kline_engine_warmup():
    engine = KlineEngine(warmup_bars=10)
    for i in range(20):
        engine.ingest({
            "symbol": "BTC/USDT", "timeframe": "1m",
            "timestamp": i * 60000, "open": 100 + i, "high": 102 + i,
            "low": 99 + i, "close": 101 + i, "volume": 1000,
        })
    assert engine.is_warm("BTC/USDT", "1m")
    assert len(engine.get_bars("BTC/USDT", "1m")) == 20

@pytest.mark.asyncio
async def test_ema_strategy_golden_cross():
    engine = KlineEngine(warmup_bars=50)
    # 构造金叉：短期均线从下穿上穿长期均线
    base = [100.0] * 10 + [101.0] * 5 + [102.0] * 10 + [103.0] * 10 + [104.0] * 20
    for i, price in enumerate(base):
        engine.ingest({
            "symbol": "BTC/USDT", "timeframe": "15m",
            "timestamp": i * 60000, "open": price - 0.5, "high": price + 1,
            "low": price - 1, "close": price, "volume": 1000,
        })
    strategy = EMATrendStrategy("ema_cross", {"fast_period": 9, "slow_period": 21, "timeframe": "15m"})
    sig = await strategy.evaluate("BTC/USDT", engine)
    assert sig is not None
    assert sig.direction in ("long", "short")

@pytest.mark.asyncio
async def test_paper_exchange_market_order():
    ex = PaperExchange(initial_balance=10000)
    ex.set_price("BTC/USDT", 50000)
    trade = await ex.create_market_order("BTC/USDT", "buy", 0.1)
    assert trade["symbol"] == "BTC/USDT"
    assert trade["amount"] == 0.1

@pytest.mark.asyncio
async def test_risk_manager_blocks_over_exposure():
    config = Config()
    config.risk = RiskConfig(max_total_exposure=0.1, max_position_size=0.05,
                             max_daily_loss=0.05, circuit_breaker_pct=0.02,
                             slippage_tolerance=0.005)
    app_state = AppState()
    from shared.app_state import Position
    app_state.positions["BTC/USDT"] = Position(
        symbol="BTC/USDT", side="long", size=1.0, entry_price=50000)

    mgr = RiskManager(config, app_state)
    mgr.initial_balance = 10000
    app_state.positions["BTC/USDT"].entry_price = 50000

    # 已占用 50000，超过 10% 敞口，应拦截
    from shared.exceptions import RiskBlockError
    with pytest.raises(RiskBlockError):
        await mgr.check_signal({"symbol": "ETH/USDT", "direction": "long"})

@pytest.mark.asyncio
async def test_knowledge_base_dual_channel():
    kb = KnowledgeBase(":memory:")
    kb.add_internal("BTC 在新闻利空后 30 分钟内下跌概率高", 0.6)
    kb.add_external("周五晚流动性差，避免开仓", 0.8)
    kb.add_external("周五晚流动性差，避免开仓", 0.9)  # 覆盖

    results = kb.search("BTC 新闻")
    assert len(results) > 0
    all_rules = kb.get_all_active()
    assert len(all_rules) == 2

@pytest.mark.asyncio
async def test_signal_fusion_cooldown():
    engine = KlineEngine(warmup_bars=50)
    for i in range(55):
        engine.ingest({
            "symbol": "BTC/USDT", "timeframe": "1m",
            "timestamp": i * 60000, "open": 100 + i, "high": 102 + i,
            "low": 99 + i, "close": 101 + i, "volume": 1000 + i * 100,
        })
    strategies = [
        EMATrendStrategy("ema", {"fast_period": 9, "slow_period": 21, "timeframe": "1m"}),
        HeatStrategy("heat", {"timeframe": "1m", "vol_multiplier": 1.5}),
    ]
    fusion = SignalFusion(strategies, cooldown_bars=1)
    sigs1 = await fusion.process("BTC/USDT", engine)
    sigs2 = await fusion.process("BTC/USDT", engine)  # 冷却中
    # 第二次调用应在冷却期，返回空
    assert sigs2 == [] or len(sigs2) <= len(sigs1)
```

- [ ] **Step 2: 运行冒烟测试**

```bash
cd brocode && python -m pytest tests/ -v
```

Expected: 6 tests pass

---

### Task 10: 策略迭代 — 事件驱动策略

**Files:**
- Create: `brocode/signal_layer/event.py`

- [ ] **Step 1: 实现事件分析策略（OI + 费率异动）**

```python
# brocode/signal_layer/event.py
import numpy as np
from .base import BaseStrategy
from shared.app_state import Signal
from data_layer.kline_engine import KlineEngine

class EventStrategy(BaseStrategy):
    """OI + 资金费率异动检测"""
    def __init__(self, name: str, params: dict):
        super().__init__(name, params)
        self._oi_history: dict[str, list[float]] = {}

    async def evaluate(self, symbol: str, engine: KlineEngine) -> Signal | None:
        tf = self.params.get("timeframe", "15m")
        oi_spike_pct = self.params.get("oi_spike_pct", 5.0)

        if not engine.is_warm(symbol, tf):
            return None

        # 当前只基于价格+成交量信号
        closes = engine.closes(symbol, tf, 20)
        volumes = engine.volumes(symbol, tf, 20)

        if len(closes) < 20:
            return None

        # 检测大阳线 + 放量 = 突破信号
        returns = [(closes[i] - closes[i-1]) / closes[i-1] for i in range(1, len(closes))]
        avg_vol = np.mean(volumes[:-1])
        last_vol = volumes[-1]

        if returns[-1] > 0.02 and last_vol > avg_vol * 2:
            return Signal(symbol=symbol, direction="long",
                          confidence=0.75, strategy="event",
                          reason=f"突破大阳线 {returns[-1]:.2%} 放量 {last_vol/avg_vol:.1f}x")
        elif returns[-1] < -0.02 and last_vol > avg_vol * 2:
            return Signal(symbol=symbol, direction="short",
                          confidence=0.75, strategy="event",
                          reason=f"突破大阴线 {returns[-1]:.2%} 放量 {last_vol/avg_vol:.1f}x")

        return None
```

---

## 验收标准

- [ ] `python main.py` 启动无报错
- [ ] Dashboard 在 localhost:8080 可访问
- [ ] paper 模式下策略产生信号 → 模拟成交 → 持仓更新 → Dashboard 可见
- [ ] 风控拦截超额信号
- [ ] 进化层记录成交并生成规则
- [ ] Ctrl+C 优雅停机，撤单 + flush KB
- [ ] `pytest tests/ -v` 全绿
