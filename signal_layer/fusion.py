"""
信号融合层 — 加权投票 + entry/exit 双阈值判定。

- 各策略按权重投票，产出 long/short/exit_long/exit_short
- 权重可由进化层自适应调整（热更新）
- exit 信号优先于 entry 信号
"""

import time
from data_layer.kline_engine import KlineEngine
from shared.app_state import Signal, AppState
from shared.config import DEFAULT_FUSION_WEIGHTS


class SignalFusion:
    def __init__(self, strategies: list, config, app_state: AppState = None,
                 regime_filter=None):
        self.strategies = strategies
        self.app_state = app_state
        self.regime_filter = regime_filter
        self.cooldown_seconds = config.cooldown_bars * 60

        fusion_cfg = getattr(config, "fusion", None)
        if fusion_cfg:
            self.weights = dict(fusion_cfg.weights)
            self.entry_diff = fusion_cfg.entry_diff
            self.min_weight = fusion_cfg.min_weight
            self.exit_threshold = fusion_cfg.exit_threshold
        else:
            self.weights = dict(DEFAULT_FUSION_WEIGHTS)
            self.entry_diff = 0.15
            self.min_weight = 0.2
            self.exit_threshold = 0.18

        self._cooldowns: dict[str, float] = {}
        self._exit_cooldowns: dict[str, float] = {}

    def update_weights(self, weights: dict):
        """热更新权重（由进化层调用）"""
        self.weights.update(weights)

    async def process(self, symbol: str, engine: KlineEngine) -> list[Signal]:
        """对单个 symbol 运行所有策略，收集 entry + exit 信号后融合"""
        signals = []
        exit_signals = []

        for st in self.strategies:
            try:
                sig = await st.evaluate(symbol, engine)
                if sig is not None:
                    signals.append(sig)
            except Exception as e:
                logger.warning("策略 %s evaluate 异常: %s", st.name, e)

        # 收集策略自身的退出信号
        pos = None
        if self.app_state is not None:
            async with self.app_state.lock:
                pos = self.app_state.positions.get(symbol)

        if pos is not None:
            for st in self.strategies:
                try:
                    exit_sig = await st.evaluate_exit(symbol, engine, pos)
                    if exit_sig is not None:
                        exit_signals.append(exit_sig)
                except Exception as e:
                    logger.warning("策略 %s evaluate_exit 异常: %s", st.name, e)

        return self._fuse(symbol, signals, exit_signals, pos)

    def _current_weights(self) -> dict:
        """读取当前权重（优先使用 AppState 中的自适应权重）"""
        if self.app_state is not None and self.app_state.fusion_weights:
            return self.app_state.fusion_weights
        return self.weights

    def _fuse(self, symbol: str, signals: list[Signal],
              exit_signals: list[Signal] = None,
              pos=None) -> list[Signal]:
        """加权融合 + 冷却 + entry/exit 判定。pos 由调用方加锁读取后传入，避免竞态。"""
        if exit_signals is None:
            exit_signals = []

        # --- 策略退出信号优先（有独立冷却，防止重复触发）---
        exit_last = self._exit_cooldowns.get(symbol, 0)
        if exit_signals and time.time() - exit_last >= 10:
            weights = self._current_weights()
            exit_long_weight = 0.0
            exit_short_weight = 0.0
            for s in exit_signals:
                w = weights.get(s.strategy, 0.10)
                if s.direction == "exit_long":
                    exit_long_weight += w * s.confidence
                elif s.direction == "exit_short":
                    exit_short_weight += w * s.confidence

            if exit_long_weight >= self.exit_threshold:
                self._cooldowns[symbol] = time.time()
                self._exit_cooldowns[symbol] = time.time()
                winner = max(exit_signals,
                             key=lambda s: s.confidence * weights.get(s.strategy, 0.10))
                return [Signal(
                    symbol=symbol, direction="exit_long",
                    confidence=min(1.0, exit_long_weight),
                    strategy="fusion",
                    reason=f"[策略退出] {winner.reason} (exit_w={exit_long_weight:.2f})",
                )]
            if exit_short_weight >= self.exit_threshold:
                self._cooldowns[symbol] = time.time()
                self._exit_cooldowns[symbol] = time.time()
                winner = max(exit_signals,
                             key=lambda s: s.confidence * weights.get(s.strategy, 0.10))
                return [Signal(
                    symbol=symbol, direction="exit_short",
                    confidence=min(1.0, exit_short_weight),
                    strategy="fusion",
                    reason=f"[策略退出] {winner.reason} (exit_w={exit_short_weight:.2f})",
                )]

        if not signals:
            return []

        # 市场温度过滤（季节 + BTC龙头）
        if self.regime_filter is not None:
            filtered = []
            for s in signals:
                fs = self.regime_filter.filter_signal(s, symbol)
                if fs is not None:
                    filtered.append(fs)
            signals = filtered

        if not signals:
            return []

        # 冷却检查
        last = self._cooldowns.get(symbol, 0)
        if time.time() - last < self.cooldown_seconds:
            return []

        # 加权求和
        weights = self._current_weights()
        long_weight = 0.0
        short_weight = 0.0
        for s in signals:
            w = weights.get(s.strategy, 0.10)
            if s.direction == "long":
                long_weight += w * s.confidence
            elif s.direction == "short":
                short_weight += w * s.confidence

        total_weight = long_weight + short_weight
        diff = long_weight - short_weight

        # 退出信号判定（优先级高于开仓）
        if pos is not None:
            if pos.side == "long" and short_weight >= self.exit_threshold:
                self._cooldowns[symbol] = time.time()
                reason = f"融合退出 long_weight={long_weight:.2f} short_weight={short_weight:.2f}"
                return [Signal(
                    symbol=symbol, direction="exit_long",
                    confidence=min(1.0, short_weight),
                    strategy="fusion", reason=reason,
                )]
            if pos.side == "short" and long_weight >= self.exit_threshold:
                self._cooldowns[symbol] = time.time()
                reason = f"融合退出 long_weight={long_weight:.2f} short_weight={short_weight:.2f}"
                return [Signal(
                    symbol=symbol, direction="exit_short",
                    confidence=min(1.0, long_weight),
                    strategy="fusion", reason=reason,
                )]

        # 开仓判定
        if total_weight < self.min_weight:
            return []

        if diff > self.entry_diff and long_weight >= self.min_weight:
            self._cooldowns[symbol] = time.time()
            winner = max(
                (s for s in signals if s.direction == "long"),
                key=lambda s: s.confidence)
            winner.confidence = min(1.0, long_weight)
            winner.reason = f"[融合] {winner.reason} (long={long_weight:.2f} short={short_weight:.2f})"
            return [winner]

        if diff < -self.entry_diff and short_weight >= self.min_weight:
            self._cooldowns[symbol] = time.time()
            winner = max(
                (s for s in signals if s.direction == "short"),
                key=lambda s: s.confidence)
            winner.confidence = min(1.0, short_weight)
            winner.reason = f"[融合] {winner.reason} (long={long_weight:.2f} short={short_weight:.2f})"
            return [winner]

        return []
