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
    trade_id: str = ""  # 唯一 ID，开仓时生成，平仓时复用
    leverage: float = 1.0
    margin_locked: float = 0.0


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
class StrategyRule:
    """交易策略规则 — 来源可为 knowledge / review / initial"""
    id: str
    name: str
    category: str  # entry, exit, sizing, stop_loss, filter
    condition: str  # 触发条件描述
    action: str  # 执行动作描述
    confidence_modifier: float = 0.0  # 置信度修正
    weight: float = 1.0
    source: str = "initial"  # knowledge / review / initial
    source_detail: str = ""
    enabled: bool = True
    created_at: float = 0.0
    success_count: int = 0
    fail_count: int = 0


@dataclass
class ReviewRecord:
    """交易复盘记录 — 每笔平仓后生成"""
    id: str
    trade_id: str
    symbol: str
    side: str
    strategy: str
    entry_price: float
    exit_price: float
    actual_pnl: float
    actual_pnl_pct: float
    holding_minutes: float
    # MFE/MAE
    mfe_pct: float = 0.0  # 持仓期间最大浮盈%
    mae_pct: float = 0.0  # 持仓期间最大浮亏%
    capture_ratio: float = 0.0  # actual_pnl / mfe
    # 评分
    entry_timing_score: float = 0.0  # 0-1
    exit_timing_score: float = 0.0
    stop_loss_hit: bool = False
    stop_loss_recovery: bool = False
    grade: str = ""  # A/B/C/D/F
    # 反思
    strengths: list[str] = field(default_factory=list)
    weaknesses: list[str] = field(default_factory=list)
    improvement_rule: str = ""  # 生成的改进规则
    created_at: float = 0.0


@dataclass
class AppState:
    positions: dict[str, Position] = field(default_factory=dict)
    signals: list[Signal] = field(default_factory=list)
    risk: Optional[RiskSnapshot] = None
    trades: list[dict] = field(default_factory=list)
    kb_rules: list[str] = field(default_factory=list)
    kb_groups: list[dict] = field(default_factory=list)  # [{category, rules: [{rule, confidence, source}]}]
    strategy_rules: list[StrategyRule] = field(default_factory=list)
    review_records: deque = field(default_factory=lambda: deque(maxlen=500))
    review_warnings: list[str] = field(default_factory=list)  # 复盘 session 策略级警告
    initial_balance: float = 0.0   # 由 reconcile 从交易所拉取
    portfolio_history: deque = field(default_factory=lambda: deque(maxlen=15000))
    latest_portfolio: Optional[PortfolioSnapshot] = None
    closed_positions: deque = field(default_factory=lambda: deque(maxlen=500))
    fusion_weights: dict = field(default_factory=dict)
    risk_per_trade: float = 0.15   # 可被 LossProtector 动态调整
    market_season: str = "spring"  # 由 RegimeFilter 动态更新
    square_sentiments: dict = field(default_factory=dict)  # symbol → 最新 Square 热度数据
    top_gainers: list[dict] = field(default_factory=list)  # 全市场涨幅榜 top 10
    top_mainstream: list[dict] = field(default_factory=list)  # 主流币合约涨幅 top 10
    funding_rates: dict = field(default_factory=dict)  # symbol → funding_rate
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
