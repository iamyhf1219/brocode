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
