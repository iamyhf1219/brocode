"""
市场温度过滤器 — 评估 BTC 主导的市场温度（春夏秋冬）并据此调整信号置信度。

- 春/夏/秋/冬 四季节奏，影响信号置信度
- BTC 龙头检查：BTC 走弱时压制山寨币信号
- 1h 数据不可用时回退到 15m
"""

from shared.app_state import Signal, AppState
from data_layer.kline_engine import KlineEngine


class RegimeFilter:
    @staticmethod
    def describe_rules(config) -> list[dict]:
        """返回过滤规则元数据列表，供策略板注册"""
        regime_cfg = getattr(config, "regime", None)
        enabled = regime_cfg.enabled if regime_cfg else True
        leader = regime_cfg.btc_leader_required if regime_cfg else True
        return [
            {
                "name": "浪浪·四季市场温度",
                "category": "filter",
                "condition": "BTC 1h走势+波动率 → 判定春/夏/秋/冬",
                "action": "春季×0.85 夏季×1.15 秋季×0.90 冬季×0.40；冬季低于0.75则抑制信号",
                "confidence_modifier": 0.0,
                "source": "knowledge",
                "source_detail": "bit浪浪",
                "enabled": enabled,
            },
            {
                "name": "浪浪·BTC龙头过滤",
                "category": "filter",
                "condition": "BTC 1h跌>2% 或 横盘<0.3%",
                "action": "山寨币信号置信度×0.5，低于0.5则完全抑制；BTC自身不受影响",
                "confidence_modifier": 0.0,
                "source": "knowledge",
                "source_detail": "bit浪浪",
                "enabled": leader,
            },
        ]

    def __init__(self, config, app_state: AppState, engine: KlineEngine):
        regime_cfg = getattr(config, "regime", None)
        self.enabled = regime_cfg.enabled if regime_cfg else True
        self.btc_leader_required = regime_cfg.btc_leader_required if regime_cfg else True
        self.app_state = app_state
        self.engine = engine

    def assess_season(self) -> str:
        """基于 BTC 走势和波动率判断市场温度。"""
        tf = "1h"
        if not self.engine.is_warm("BTC/USDT", tf):
            tf = "15m"
            if not self.engine.is_warm("BTC/USDT", tf):
                return "spring"

        closes = self.engine.closes("BTC/USDT", tf, 72)
        if len(closes) < 24:
            return "spring"

        mid = len(closes) // 2
        recent = closes[mid:]
        prior = closes[:mid]

        recent_ret = (recent[-1] - recent[0]) / recent[0] if recent[0] > 0 else 0
        prior_ret = (prior[-1] - prior[0]) / prior[0] if prior[0] > 0 else 0

        recent_vol = _volatility(recent)
        prior_vol = _volatility(prior)

        if recent_ret > 0.03 and recent_vol > prior_vol * 1.3:
            return "summer"
        elif recent_ret > 0.01:
            return "spring"
        elif abs(recent_ret) < 0.02 and recent_vol < prior_vol * 0.8:
            return "winter"
        elif recent_ret < -0.03:
            return "winter"
        else:
            return "autumn"

    def btc_leading(self) -> bool:
        """BTC 是否处于温和/强势上升（非横盘、非暴跌）。"""
        tf = "1h"
        if not self.engine.is_warm("BTC/USDT", tf):
            tf = "15m"
            if not self.engine.is_warm("BTC/USDT", tf):
                return True

        closes = self.engine.closes("BTC/USDT", tf, 24)
        if len(closes) < 24:
            return True

        ret = (closes[-1] - closes[0]) / closes[0] if closes[0] > 0 else 0
        if ret < -0.02:
            return False
        if abs(ret) < 0.003:
            return False
        return True

    def filter_signal(self, signal: Signal, symbol: str) -> Signal | None:
        """对信号应用季节和 BTC 龙头过滤。返回修改后的信号或 None。"""
        if not self.enabled:
            return signal

        season = self.assess_season()
        self.app_state.market_season = season

        season_mods = {
            "spring": 0.85,
            "summer": 1.15,
            "autumn": 0.90,
            "winter": 0.40,
        }
        season_mins = {
            "spring": 0.55,
            "summer": 0.45,
            "autumn": 0.60,
            "winter": 0.75,
        }

        mod = season_mods.get(season, 1.0)
        signal.confidence *= mod

        if signal.confidence < season_mins.get(season, 0.5):
            return None

        # BTC 龙头检查（只对山寨币生效）
        if symbol != "BTC/USDT" and self.btc_leader_required:
            if not self.btc_leading():
                signal.confidence *= 0.5
                if signal.confidence < 0.5:
                    return None

        signal.confidence = min(0.85, signal.confidence)
        return signal


def _volatility(prices: list) -> float:
    """平均绝对收益率 — 衡量波动率。"""
    if len(prices) < 2:
        return 0.0
    returns = [
        abs((prices[i] - prices[i - 1]) / prices[i - 1])
        for i in range(1, len(prices))
    ]
    return sum(returns) / len(returns)
