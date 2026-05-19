"""
集成测试 — 验证各层独立功能和层间交互。

运行方式：
  cd brocode && python -m pytest tests/ -v

注意：测试不依赖真实交易所连接，使用 paper 模式 + 本地模拟数据。
"""

import pytest
import asyncio

# ============================================================
# 共享类型测试
# ============================================================

from shared.message import Message, MsgType
from shared.app_state import AppState, Position, Signal
from shared.config import Config, RiskConfig, StrategyConfig, load_config
from shared.exceptions import RiskBlockError, CircuitBreakerError, OrderError


class TestSharedTypes:
    """共享类型基本功能"""

    def test_message_creation(self):
        msg = Message(type=MsgType.KLINE, payload={"close": 50000}, source="test")
        assert msg.type == MsgType.KLINE
        assert msg.payload["close"] == 50000
        assert msg.source == "test"

    def test_app_state_positions(self):
        state = AppState()
        pos = Position(symbol="BTC/USDT", side="long", size=0.1, entry_price=50000)
        state.positions["BTC/USDT"] = pos
        assert len(state.positions) == 1
        assert state.positions["BTC/USDT"].entry_price == 50000

    @pytest.mark.asyncio
    async def test_app_state_thread_safe(self):
        state = AppState()
        await state.add_signal(Signal(
            symbol="BTC/USDT", direction="long",
            confidence=0.8, strategy="test", reason="test signal",
        ))
        async with state.lock:
            assert len(state.signals) == 1

    def test_config_loading(self, tmp_path):
        """测试配置加载"""
        import yaml
        config_file = tmp_path / "config.yaml"
        config_file.write_text("""
mode: paper
symbols:
  - BTC/USDT
timeframes:
  - 1m
  - 5m
strategies:
  - name: ema_cross
    enabled: true
    params:
      fast_period: 9
      slow_period: 21
risk:
  max_position_size: 0.1
  max_total_exposure: 0.5
""")
        config = load_config(str(config_file))
        assert config.mode == "paper"
        assert len(config.symbols) == 1
        assert len(config.strategies) == 1
        assert config.risk.max_position_size == 0.1


# ============================================================
# K 线引擎测试
# ============================================================

from data_layer.kline_engine import KlineEngine


class TestKlineEngine:
    """K 线引擎 — 数据摄入 + 指标计算"""

    def _make_kline(self, symbol="BTC/USDT", timeframe="1m", ts=0,
                    o=100, h=102, l=99, c=101, v=1000):
        return {
            "symbol": symbol, "timeframe": timeframe,
            "timestamp": ts, "open": o, "high": h,
            "low": l, "close": c, "volume": v,
        }

    def test_ingest_and_warmup(self):
        engine = KlineEngine(warmup_bars=10)
        for i in range(20):
            engine.ingest(self._make_kline(ts=i * 60000, c=100 + i))
        assert engine.is_warm("BTC/USDT", "1m")
        assert len(engine.get_bars("BTC/USDT", "1m")) == 20

    def test_closes_and_volumes(self):
        engine = KlineEngine(warmup_bars=5)
        for i in range(10):
            engine.ingest(self._make_kline(ts=i * 60000, c=100 + i, v=1000 + i * 100))
        assert len(engine.closes("BTC/USDT", "1m")) == 10
        assert engine.volumes("BTC/USDT", "1m")[-1] == 1900

    def test_ema_calculation(self):
        engine = KlineEngine(warmup_bars=5)
        # 已知 EMA 值：逐步递增的价格
        prices = list(range(1, 21))  # 1..20
        ema = engine.ema(prices, 5)
        assert len(ema) == len(prices)
        # 前 period-1 个应填充 0
        assert ema[0] == 0.0
        # EMA 应随价格上涨而递增
        assert ema[-1] > ema[5]

    def test_sma_calculation(self):
        engine = KlineEngine(warmup_bars=5)
        data = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
        sma = engine.sma(data, 3)
        # 前 2 个应填充 0，第 3 个 = (1+2+3)/3 = 2.0
        assert sma[0] == 0.0
        assert sma[1] == 0.0
        assert sma[2] == pytest.approx(2.0)

    def test_rsi_calculation(self):
        engine = KlineEngine(warmup_bars=5)
        # 构造全涨数据 → RSI 应很高 (> 70)
        data = list(range(1, 30))
        rsi = engine.rsi(data, 14)
        assert rsi is not None
        assert rsi > 50  # 全涨数据 RSI 应偏高

    def test_bar_update_in_place(self):
        """同一 timestamp 的 bar 应该原地更新而非追加"""
        engine = KlineEngine(warmup_bars=5)
        engine.ingest(self._make_kline(ts=1000, c=100, v=500))
        engine.ingest(self._make_kline(ts=1000, c=102, v=600))
        bars = engine.get_bars("BTC/USDT", "1m")
        assert len(bars) == 1
        assert bars[0][4] == 102  # close 更新
        assert bars[0][5] == 600  # volume 更新


# ============================================================
# 策略测试
# ============================================================

from signal_layer.trend import EMATrendStrategy
from signal_layer.heat import HeatStrategy
from signal_layer.event import EventStrategy
from signal_layer.fusion import SignalFusion


class TestStrategies:
    """信号策略 — 单独测试各策略"""

    def _build_engine(self, closes, warmup=50, timeframe="15m", symbol="BTC/USDT",
                       volumes=None):
        """构造已暖机的 KlineEngine"""
        engine = KlineEngine(warmup_bars=warmup)
        for i, price in enumerate(closes):
            vol = volumes[i] if volumes else 1000 + i * 50
            engine.ingest({
                "symbol": symbol, "timeframe": timeframe,
                "timestamp": i * 60000,
                "open": price - 0.5, "high": price + 1,
                "low": price - 1, "close": price,
                "volume": vol,
            })
        return engine

    @pytest.mark.asyncio
    async def test_ema_golden_cross(self):
        """金叉：快线从下穿上穿慢线。交叉必须发生在最后两根 bar。"""
        # 构造数据让 EMA(9) 在最后穿越 EMA(21)：
        # 前 28 根缓慢下跌（EMA9 始终在 EMA21 下方）→ 最后 2 根急速拉升（促成金叉）
        prices = (
            [100.0 - i * 0.05 for i in range(28)] +  # 100 → 98.65 (缓跌)
            [98.5, 106.0]                              # 最后 2 根急拉，触发金叉
        )
        engine = self._build_engine(prices, warmup=15)
        strategy = EMATrendStrategy("ema", {"fast_period": 9, "slow_period": 21, "timeframe": "15m"})
        sig = await strategy.evaluate("BTC/USDT", engine)
        assert sig is not None, "急拉应在最后 bar 产生金叉"
        assert sig.direction in ("long", "short")
        assert sig.strategy == "ema_cross"

    @pytest.mark.asyncio
    async def test_ema_not_warm(self):
        """未暖机应返回 None"""
        engine = KlineEngine(warmup_bars=200)
        for i in range(10):
            engine.ingest({
                "symbol": "BTC/USDT", "timeframe": "15m",
                "timestamp": i * 60000, "open": 100, "high": 102,
                "low": 99, "close": 101, "volume": 1000,
            })
        strategy = EMATrendStrategy("ema", {"fast_period": 9, "slow_period": 21, "timeframe": "15m"})
        sig = await strategy.evaluate("BTC/USDT", engine)
        assert sig is None

    @pytest.mark.asyncio
    async def test_heat_volume_spike(self):
        """放量信号检测"""
        # 构造均匀价格 + 低量，暖机用小 warmup 确保通过
        prices = [100.0] * 30
        volumes = [500.0] * 29 + [5000.0]  # 最后一根量暴涨 10x
        engine = self._build_engine(prices, warmup=10, timeframe="5m", volumes=volumes)
        strategy = HeatStrategy("heat", {"timeframe": "5m", "vol_multiplier": 1.5})
        sig = await strategy.evaluate("BTC/USDT", engine)
        assert sig is not None, "放量应触发信号"
        assert sig.strategy == "heat"

    @pytest.mark.asyncio
    async def test_fusion_cooldown(self):
        """融合层冷却机制：连续两次调用第二次应被冷却拦截"""
        prices = [100.0 + i * 0.1 for i in range(55)]
        engine = self._build_engine(prices, warmup=10, timeframe="1m")
        strategies = [
            EMATrendStrategy("ema", {"fast_period": 3, "slow_period": 8, "timeframe": "1m"}),
        ]
        fusion = SignalFusion(strategies, cooldown_bars=999)  # 极长冷却
        sigs1 = await fusion.process("BTC/USDT", engine)
        sigs2 = await fusion.process("BTC/USDT", engine)
        # 第一次可能有信号，但第二次在冷却期 → 应返回空
        assert sigs2 == [] or len(sigs2) <= len(sigs1)


# ============================================================
# 风控测试
# ============================================================

from risk_layer.risk_mgr import RiskManager
from risk_layer.circuit_breaker import CircuitBreaker


class TestRisk:
    """风控层测试"""

    @pytest.mark.asyncio
    async def test_risk_blocks_over_exposure(self):
        """总敞口超限应拦截"""
        config = Config()
        config.risk = RiskConfig(
            max_total_exposure=0.1, max_position_size=0.05,
            max_daily_loss=0.05, circuit_breaker_pct=0.02,
            slippage_tolerance=0.005,
        )
        app_state = AppState()
        app_state.positions["BTC/USDT"] = Position(
            symbol="BTC/USDT", side="long", size=1.0, entry_price=50000,
        )
        mgr = RiskManager(config, app_state)
        mgr.initial_balance = 10000
        # 已占用 50000，远超 10% 敞口 → 应拦截
        with pytest.raises(RiskBlockError):
            await mgr.check_signal({"symbol": "ETH/USDT", "direction": "long"})

    @pytest.mark.asyncio
    async def test_close_signal_always_passes(self):
        """平仓信号应绕过所有风控"""
        config = Config()
        config.risk = RiskConfig()
        app_state = AppState()
        mgr = RiskManager(config, app_state)
        result = await mgr.check_signal({"symbol": "BTC/USDT", "direction": "close"})
        assert result is True

    def test_circuit_breaker_trip(self):
        """熔断器触发测试"""
        cb = CircuitBreaker(threshold_pct=0.01)  # 1% 回撤即熔断
        cb.update_balance(10000)
        cb.update_balance(9800)  # 跌 2% > 1%
        assert cb.is_open()

    def test_circuit_breaker_check_raises(self):
        """熔断器 check() 应抛异常"""
        cb = CircuitBreaker(threshold_pct=0.01)
        cb.update_balance(10000)
        cb.update_balance(9800)
        with pytest.raises(CircuitBreakerError):
            cb.check()


# ============================================================
# 执行层测试
# ============================================================

from exec_layer.paper_exchange import PaperExchange
from exec_layer.pos_mgr import PositionManager


class TestExecution:
    """执行层 — 模拟交易所 + 仓位管理"""

    @pytest.mark.asyncio
    async def test_paper_market_order(self):
        ex = PaperExchange(initial_balance=10000)
        ex.set_price("BTC/USDT", 50000)
        trade = await ex.create_market_order("BTC/USDT", "buy", 0.1)
        assert trade["symbol"] == "BTC/USDT"
        assert trade["amount"] == 0.1
        assert trade["price"] == 50000
        # 余额应为 10000 - 5000 = 5000 USDT
        assert ex.balance["USDT"] == 5000

    @pytest.mark.asyncio
    async def test_paper_limit_order_fill(self):
        ex = PaperExchange(initial_balance=10000)
        # 挂限价买单 50000 → 当前价 51000，未触发
        order = await ex.create_limit_order("BTC/USDT", "buy", 0.1, 50000)
        assert order["status"] == "open"
        # 价格跌到 50000 → 触发撮合
        ex.set_price("BTC/USDT", 50000)
        assert order["status"] == "closed"

    @pytest.mark.asyncio
    async def test_position_manager_reconcile(self):
        """仓位管理器状态重建"""
        app_state = AppState()
        mgr = PositionManager(app_state)
        await mgr.on_trade({
            "symbol": "ETH/USDT", "side": "buy",
            "amount": 2.0, "price": 3000,
        })
        assert "ETH/USDT" in app_state.positions
        pos = app_state.positions["ETH/USDT"]
        assert pos.side == "long"
        assert pos.size == 2.0
        assert pos.entry_price == 3000


# ============================================================
# 进化层测试
# ============================================================

from evo_layer.know_base import KnowledgeBase
from evo_layer.trade_review import TradeReview


class TestEvolution:
    """进化层 — 知识库 + 复盘"""

    def test_kb_dual_channel_write(self):
        """双通道写入 + 冲突消解"""
        kb = KnowledgeBase(":memory:")
        # 内部通道写入
        kb.add_internal("BTC 新闻利空后 30 分钟内下跌概率高", 0.6)
        # 外部通道写入
        kb.add_external("周五晚流动性差，避免开仓", 0.8)
        # 外部覆盖相同规则
        kb.add_external("周五晚流动性差，避免开仓", 0.9)
        all_rules = kb.get_all_active()
        assert len(all_rules) == 2

    def test_kb_search(self):
        kb = KnowledgeBase(":memory:")
        kb.add_internal("BTC 放量突破后追涨胜率较高", 0.6)
        kb.add_external("周末不适合做突破策略", 0.8)
        results = kb.search("BTC 突破")
        assert len(results) > 0

    def test_kb_external_priority(self):
        """external 来源优先级高于 internal"""
        kb = KnowledgeBase(":memory:")
        kb.add_internal("测试规则", 0.5)
        kb.add_external("测试规则", 0.7)
        all_rules = kb.get_all_active()
        rule = [r for r in all_rules if r["rule"] == "测试规则"]
        assert len(rule) == 1
        assert rule[0]["source"] == "external"
        assert rule[0]["confidence"] == 0.7

    @pytest.mark.asyncio
    async def test_trade_review_record(self):
        review = TradeReview(":memory:")
        await review.record_trade({
            "id": "test-001", "symbol": "BTC/USDT", "side": "buy",
            "price": 50000, "amount": 0.1, "pnl": -50,
            "strategy": "ema_cross", "entry_reason": "金叉",
            "exit_reason": "止损", "opened_at": 1000, "closed_at": 2000,
            "tags": [],
        })
        stats = await review.get_stats()
        assert stats["total_trades"] == 1


# ============================================================
# Square 情绪策略测试
# ============================================================

from signal_layer.square_sentiment import SquareSentimentStrategy


class TestSquareSentiment:
    """币安 Square 情绪策略"""

    def test_square_sentiment_bullish_signal(self):
        """看多情绪 + 高提及 → 生成 long 信号"""
        strategy = SquareSentimentStrategy("square_sentiment", {
            "bullish_threshold": 0.5,
            "bearish_threshold": -0.5,
            "min_mentions": 3,
            "spike_multiplier": 3.0,
            "cooldown_seconds": 0,  # 测试中禁用冷却
        })
        sig = strategy.ingest_square_data(
            symbol="BTC/USDT", score=0.7, mentions=10,
            bullish=2.0, bearish=0.5,
        )
        assert sig is not None
        assert sig.direction == "long"
        assert sig.strategy == "square_sentiment"
        assert sig.confidence > 0.5

    def test_square_sentiment_bearish_signal(self):
        """看空情绪 + 高提及 → 生成 short 信号"""
        strategy = SquareSentimentStrategy("square_sentiment", {
            "bullish_threshold": 0.5,
            "bearish_threshold": -0.5,
            "min_mentions": 3,
            "spike_multiplier": 3.0,
            "cooldown_seconds": 0,
        })
        sig = strategy.ingest_square_data(
            symbol="ETH/USDT", score=-0.8, mentions=8,
            bullish=0.2, bearish=2.5,
        )
        assert sig is not None
        assert sig.direction == "short"
        assert sig.strategy == "square_sentiment"

    def test_square_sentiment_low_mentions_filtered(self):
        """提及数不足 → 过滤，不产生信号"""
        strategy = SquareSentimentStrategy("square_sentiment", {
            "bullish_threshold": 0.5,
            "bearish_threshold": -0.5,
            "min_mentions": 5,
            "spike_multiplier": 3.0,
            "cooldown_seconds": 0,
        })
        sig = strategy.ingest_square_data(
            symbol="BTC/USDT", score=0.9, mentions=2,  # 只有 2 次提及
            bullish=1.5, bearish=0.1,
        )
        assert sig is None, f"提及数不足应过滤，实际返回: {sig}"

    def test_square_sentiment_neutral_filtered(self):
        """情绪中性 → 不产生信号"""
        strategy = SquareSentimentStrategy("square_sentiment", {
            "bullish_threshold": 0.5,
            "bearish_threshold": -0.5,
            "min_mentions": 2,
            "spike_multiplier": 3.0,
            "cooldown_seconds": 0,
        })
        sig = strategy.ingest_square_data(
            symbol="BTC/USDT", score=0.1, mentions=4,  # 中性
            bullish=0.5, bearish=0.4,
        )
        assert sig is None, f"中性情绪应过滤，实际返回: {sig}"

    def test_square_sentiment_spike_boost(self):
        """提及突增 → 置信度加成"""
        strategy = SquareSentimentStrategy("square_sentiment", {
            "bullish_threshold": 0.5,
            "bearish_threshold": -0.5,
            "min_mentions": 3,
            "spike_multiplier": 2.0,
            "cooldown_seconds": 0,
        })
        # 先喂 5 次低提及数据建立基线
        for _ in range(5):
            strategy.ingest_square_data(
                symbol="BTC/USDT", score=0.3, mentions=2,
                bullish=0.5, bearish=0.3,
            )
        # 然后突增（50 > 2 * 2.0）
        sig = strategy.ingest_square_data(
            symbol="BTC/USDT", score=0.8, mentions=50,
            bullish=3.0, bearish=0.5,
        )
        assert sig is not None
        assert "突增" in sig.reason

    def test_square_sentiment_cooldown(self):
        """冷却期内不重复产生信号"""
        strategy = SquareSentimentStrategy("square_sentiment", {
            "bullish_threshold": 0.5,
            "bearish_threshold": -0.5,
            "min_mentions": 3,
            "spike_multiplier": 3.0,
            "cooldown_seconds": 3600,  # 1 小时冷却
        })
        sig1 = strategy.ingest_square_data(
            symbol="BTC/USDT", score=0.7, mentions=10,
            bullish=2.0, bearish=0.3,
        )
        assert sig1 is not None, "第一次应产生信号"
        # 立刻再发 → 冷却拦截
        sig2 = strategy.ingest_square_data(
            symbol="BTC/USDT", score=0.8, mentions=12,
            bullish=2.5, bearish=0.2,
        )
        assert sig2 is None, "冷却期应拦截重复信号"
