"""
交易复盘引擎 — 每笔平仓后分析入场/出场/止损质量，计算 MFE/MAE，生成改进规则。

分析维度：
1. 入场时机 — 开仓后是否先经历浮亏？
2. 出场时机 — 实际盈利 vs 持仓期间最大浮盈（capture_ratio）
3. 止损质量 — 是否被扫出后价格反转？
4. 持仓时长 — 是否过早平仓或持仓过久？

评分标准：
- A (>=0.8): 捕捉了80%以上最大浮盈
- B (0.6-0.8): 良好
- C (0.4-0.6): 及格
- D (0.2-0.4): 较差
- F (<0.2): 严重失误
"""

import time
import logging
from dataclasses import dataclass
from shared.app_state import ReviewRecord, StrategyRule

logger = logging.getLogger(__name__)


class ReviewBoard:
    """交易复盘板 — 分析每笔平仓并生成改进规则"""

    def __init__(self, app_state, kline_engine=None):
        self.app_state = app_state
        self.kline_engine = kline_engine
        self._last_reviewed_trade_id = None

    def analyze(self, closed_position, open_trade: dict = None) -> ReviewRecord | None:
        """
        对一笔已平仓交易进行复盘分析。

        Args:
            closed_position: ClosedPosition dataclass
            open_trade: 原始开仓信号字典（含 reason, strategy 等）

        Returns:
            ReviewRecord 或 None（如果已分析过）
        """
        trade_id = getattr(closed_position, 'trade_id', '') or ''
        if trade_id and trade_id == self._last_reviewed_trade_id:
            return None
        self._last_reviewed_trade_id = trade_id

        sym = closed_position.symbol
        side = closed_position.side
        entry = closed_position.entry_price
        exit_p = closed_position.exit_price
        pnl = closed_position.pnl
        pnl_pct = closed_position.pnl_pct
        opened_at = closed_position.opened_at
        closed_at = closed_position.closed_at
        strategy = closed_position.strategy

        holding_minutes = (closed_at - opened_at) / 60.0 if opened_at and closed_at else 0

        # === 通过 K 线计算 MFE / MAE ===
        mfe_pct = 0.0
        mae_pct = 0.0
        if self.kline_engine and opened_at and closed_at:
            mfe_pct, mae_pct = self._calc_mfe_mae(sym, side, entry, opened_at, closed_at)

        # === capture_ratio: 实际盈利占最大浮盈的比例 ===
        if side == "long":
            max_gain = mfe_pct
        else:
            max_gain = mfe_pct  # MFE already signed correctly

        if abs(max_gain) > 0.001:
            capture_ratio = abs(pnl_pct / max_gain) if max_gain != 0 else 1.0
        else:
            capture_ratio = 1.0 if pnl >= 0 else 0.0
        capture_ratio = min(1.0, capture_ratio)  # cap at 1.0

        # === 入场评分 ===
        entry_score = self._score_entry(mae_pct)

        # === 出场评分 ===
        exit_score = self._score_exit(capture_ratio, pnl, mfe_pct)

        # === 止损检测 ===
        stop_hit = pnl < 0 and abs(mae_pct) > abs(pnl_pct) * 1.5
        stop_recovery = stop_hit and mfe_pct > 0

        # === 综合评级 ===
        grade = self._assign_grade(capture_ratio, entry_score, exit_score, pnl)

        # === 反思：识别强弱项 ===
        strengths, weaknesses = self._reflect(
            capture_ratio, entry_score, exit_score,
            mfe_pct, mae_pct, pnl, holding_minutes, stop_hit, stop_recovery,
        )

        # === 生成改进规则 ===
        improvement = self._generate_improvement(
            weaknesses, sym, strategy, pnl, capture_ratio,
            mfe_pct, mae_pct, holding_minutes,
        )

        record = ReviewRecord(
            id=f"review_{trade_id}",
            trade_id=trade_id,
            symbol=sym,
            side=side,
            strategy=strategy,
            entry_price=entry,
            exit_price=exit_p,
            actual_pnl=pnl,
            actual_pnl_pct=pnl_pct,
            holding_minutes=round(holding_minutes, 1),
            mfe_pct=round(mfe_pct, 4),
            mae_pct=round(mae_pct, 4),
            capture_ratio=round(capture_ratio, 3),
            entry_timing_score=round(entry_score, 2),
            exit_timing_score=round(exit_score, 2),
            stop_loss_hit=stop_hit,
            stop_loss_recovery=stop_recovery,
            grade=grade,
            strengths=strengths,
            weaknesses=weaknesses,
            improvement_rule=improvement,
            created_at=time.time(),
        )

        # 存入 AppState
        self.app_state.review_records.append(record)
        logger.info(
            "复盘 [%s] %s: 评级=%s capture=%.0f%% MFE=%.1f%% MAE=%.1f%% → %s",
            sym, side, grade, capture_ratio * 100, mfe_pct * 100, mae_pct * 100,
            improvement or "无改进建议",
        )

        return record

    def _calc_mfe_mae(self, symbol: str, side: str, entry: float,
                      opened_at: float, closed_at: float) -> tuple[float, float]:
        """利用 K 线引擎计算持仓期间的 MFE 和 MAE"""
        closes = self.kline_engine.closes(symbol, "1m", 0)
        if not closes:
            return 0.0, 0.0

        mfe = 0.0
        mae = 0.0
        for c in closes:
            if side == "long":
                pct = (c - entry) / entry
            else:
                pct = (entry - c) / entry
            if pct > mfe:
                mfe = pct
            if pct < mae:
                mae = pct
        return mfe, mae

    @staticmethod
    def _score_entry(mae_pct: float) -> float:
        """入场评分：开仓后最大回撤越小越好"""
        if abs(mae_pct) < 0.005:
            return 1.0
        if abs(mae_pct) < 0.01:
            return 0.8
        if abs(mae_pct) < 0.02:
            return 0.6
        if abs(mae_pct) < 0.04:
            return 0.4
        return 0.2

    @staticmethod
    def _score_exit(capture_ratio: float, pnl: float, mfe_pct: float) -> float:
        """出场评分：捕捉了多少最大浮盈"""
        if pnl >= 0 and capture_ratio >= 0.9:
            return 1.0
        if capture_ratio >= 0.7:
            return 0.8
        if capture_ratio >= 0.5:
            return 0.6
        if capture_ratio >= 0.3:
            return 0.4
        return 0.2

    @staticmethod
    def _assign_grade(capture_ratio: float, entry_score: float,
                      exit_score: float, pnl: float) -> str:
        avg = (capture_ratio + entry_score + exit_score) / 3.0
        if avg >= 0.8:
            return "A"
        if avg >= 0.6:
            return "B"
        if avg >= 0.4:
            return "C"
        if avg >= 0.2:
            return "D"
        return "F"

    @staticmethod
    def _reflect(capture_ratio, entry_score, exit_score,
                 mfe_pct, mae_pct, pnl, holding_minutes,
                 stop_hit, stop_recovery):
        strengths = []
        weaknesses = []

        if entry_score >= 0.8:
            strengths.append("入场精准，开仓后回撤极小")
        elif entry_score <= 0.3:
            weaknesses.append("入场过早，开仓后经历较大回撤")

        if capture_ratio >= 0.8:
            strengths.append(f"出场优秀，捕获了{capture_ratio*100:.0f}%最大浮盈")
        elif capture_ratio <= 0.3 and mfe_pct > 0.02:
            weaknesses.append(f"出场过差，仅捕获{capture_ratio*100:.0f}%最大浮盈(最高{mfe_pct*100:.1f}%)")

        if stop_hit and stop_recovery:
            weaknesses.append("被止损扫出后价格反转，止损距离可能过紧")
        elif stop_hit:
            weaknesses.append("止损被触发，未能在更优位置主动平仓")

        if pnl > 0 and capture_ratio < 0.5 and mfe_pct > pnl * 3:
            weaknesses.append("盈利交易但过早止盈，错失更大利润")

        if holding_minutes < 1:
            weaknesses.append("持仓时间过短（<1分钟），可能过度交易")
        elif holding_minutes > 60 * 24:
            weaknesses.append("持仓超过24小时，检查是否符合策略预期")

        if not strengths:
            strengths.append("无特别亮点")
        if not weaknesses:
            weaknesses.append("整体执行良好")

        return strengths, weaknesses

    @staticmethod
    def _generate_improvement(weaknesses, symbol, strategy,
                              pnl, capture_ratio, mfe_pct, mae_pct, holding_minutes):
        """根据弱点生成具体的改进规则"""
        rules = []
        for w in weaknesses:
            if "入场过早" in w:
                rules.append(f"入场时机优化：{strategy} 策略等待确认信号（如二次放量）再入场")
            if "出场过差" in w:
                rules.append(f"止盈策略优化：{strategy} 策略在浮盈>2%时启用移动止盈锁定利润")
            if "止损" in w:
                rules.append(f"止损距离优化：{strategy} 策略将止损放宽至ATR×2.0，减少被震荡扫出")
            if "过早止盈" in w:
                rules.append(f"持仓耐心优化：{strategy} 策略在趋势未反转时不主动止盈，仅移动止损")
            if "过度交易" in w:
                rules.append(f"交易频率优化：增加{strategy} 策略冷却时间或提高开仓阈值")
        return "; ".join(rules) if rules else ""

    def get_stats(self) -> dict:
        """汇总复盘统计"""
        records = list(self.app_state.review_records)
        if not records:
            return {"total": 0}

        grades = {"A": 0, "B": 0, "C": 0, "D": 0, "F": 0}
        total_capture = 0.0
        total_pnl = 0.0
        wins = 0
        for r in records:
            grades[r.grade] = grades.get(r.grade, 0) + 1
            total_capture += r.capture_ratio
            total_pnl += r.actual_pnl
            if r.actual_pnl > 0:
                wins += 1

        n = len(records)
        return {
            "total": n,
            "grades": grades,
            "avg_capture_ratio": round(total_capture / n, 3),
            "total_pnl": round(total_pnl, 2),
            "win_rate": round(wins / n, 3),
            "top_weaknesses": self._top_weaknesses(records),
        }

    @staticmethod
    def _top_weaknesses(records: list[ReviewRecord], top_n: int = 5) -> list[str]:
        """提取最常见的弱点"""
        from collections import Counter
        counter = Counter()
        for r in records:
            for w in r.weaknesses:
                counter[w] += 1
        return [w for w, _ in counter.most_common(top_n)]
