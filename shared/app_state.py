from collections import deque
from dataclasses import dataclass, field
import asyncio
from typing import Optional


@dataclass
class Position:
    symbol: str
    side: str
    size: float
    entry_price: float
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None
    opened_at: float = 0.0
    open_reason: str = ""
    strategy: str = ""


@dataclass
class ClosedPosition:
    symbol: str
    side: str
    size: float
    entry_price: float
    exit_price: float
    pnl: float
    pnl_pct: float
    opened_at: float
    closed_at: float
    open_reason: str
    strategy: str


@dataclass
class Signal:
    symbol: str
    direction: str
    confidence: float
    strategy: str
    reason: str


@dataclass
class RiskSnapshot:
    total_exposure: float
    available_balance: float
    daily_pnl: float
    positions: list[Position]


@dataclass
class PortfolioSnapshot:
    timestamp: float
    total_equity: float
    available_usdt: float
    position_value: float
    unrealized_pnl: float
    daily_pnl: float
    daily_pnl_pct: float


@dataclass
class AppState:
    positions: dict[str, Position] = field(default_factory=dict)
    signals: list[Signal] = field(default_factory=list)
    risk: Optional[RiskSnapshot] = None
    trades: list[dict] = field(default_factory=list)
    kb_rules: list[str] = field(default_factory=list)
    initial_balance: float = 0.0   # 由 reconcile 从交易所拉取
    portfolio_history: deque = field(default_factory=lambda: deque(maxlen=15000))
    latest_portfolio: Optional[PortfolioSnapshot] = None
    closed_positions: deque = field(default_factory=lambda: deque(maxlen=500))
    fusion_weights: dict = field(default_factory=dict)
    risk_per_trade: float = 0.15   # 可被 LossProtector 动态调整
    square_sentiments: dict = field(default_factory=dict)  # symbol → 最新 Square 热度数据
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
