"""
策略规则板 — 结构化存储交易决策规则，可被复盘反馈优化。

规则来源：
- initial: 从 config.yaml 策略参数初始化
- review: 复盘引擎分析弱点后自动生成
- knowledge: 知识库消化外部资料后提炼

规则在执行层被查询，用于修正信号置信度或添加过滤条件。
"""

import time
import logging
from shared.app_state import StrategyRule

logger = logging.getLogger(__name__)

# 初始规则集 — 清空
INITIAL_RULES = []


class StrategyBoard:
    """策略规则板 — 管理规则的增删改查和自动优化"""

    def __init__(self, app_state):
        self.app_state = app_state
        self._init_defaults()

    def _init_defaults(self):
        """载入初始规则（如尚未初始化）"""
        existing_ids = {r.id for r in self.app_state.strategy_rules}
        for rule in INITIAL_RULES:
            if rule.id not in existing_ids:
                rule.created_at = time.time()
                self.app_state.strategy_rules.append(rule)

    def get_enabled(self, category: str = None) -> list[StrategyRule]:
        """获取所有启用的规则"""
        rules = [r for r in self.app_state.strategy_rules if r.enabled]
        if category:
            rules = [r for r in rules if r.category == category]
        return rules

    def get_all(self) -> list[StrategyRule]:
        return list(self.app_state.strategy_rules)

    def add_rule(self, rule: StrategyRule):
        """添加新规则（来自复盘或知识库）"""
        existing_ids = {r.id for r in self.app_state.strategy_rules}
        if rule.id in existing_ids:
            # 更新已有规则的成功/失败计数
            for existing in self.app_state.strategy_rules:
                if existing.id == rule.id:
                    existing.success_count += rule.success_count
                    existing.fail_count += rule.fail_count
                    return existing
        rule.created_at = time.time()
        self.app_state.strategy_rules.append(rule)
        logger.info("新策略规则: [%s] %s (来源: %s)", rule.category, rule.name, rule.source)
        return rule

    def toggle(self, rule_id: str) -> bool:
        """切换规则启用状态"""
        for r in self.app_state.strategy_rules:
            if r.id == rule_id:
                r.enabled = not r.enabled
                return r.enabled
        return False

    def record_outcome(self, rule_id: str, pnl: float):
        """记录规则关联的盈亏结果"""
        for r in self.app_state.strategy_rules:
            if r.id == rule_id:
                if pnl > 0:
                    r.success_count += 1
                else:
                    r.fail_count += 1
                # 连续失败5次以上自动禁用
                if r.fail_count >= 5 and r.success_count == 0:
                    r.enabled = False
                    logger.warning("规则 [%s] 连续%d次失败，自动禁用", r.name, r.fail_count)
                return

    def apply_to_signal(self, signal_confidence: float, strategy_name: str,
                        direction: str) -> float:
        """
        将匹配的规则应用于信号置信度。
        返回修正后的置信度（clamped to [0, 1]）。
        """
        modified = signal_confidence
        for rule in self.get_enabled():
            if rule.source_detail and strategy_name not in rule.source_detail:
                continue
            # 抑制类规则
            if rule.confidence_modifier < 0:
                if rule.confidence_modifier <= -1.0:
                    return 0.0  # 完全过滤
                modified += rule.confidence_modifier
            # 增强类规则
            elif rule.confidence_modifier > 0:
                modified += rule.confidence_modifier
        return max(0.0, min(1.0, modified))
