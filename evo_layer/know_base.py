"""
知识库 — SQLite 存储 + 关键词检索，支持双通道写入。

优化点：
- 连接复用（单例连接池），避免每次操作重新打开 DB
- 搜索去重逻辑简化
- 预编译正则（后续升级向量检索的钩子预留）
"""

import sqlite3
import time
import re
import threading


class KnowledgeBase:
    def __init__(self, db_path: str = "brocode_kb.db"):
        self.db_path = db_path
        self._local = threading.local()
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
        """获取当前线程的 SQLite 连接（线程安全，复用连接）"""
        if not hasattr(self._local, "conn") or self._local.conn is None:
            if self.db_path == ":memory:":
                self._local.conn = sqlite3.connect(
                    "file::memory:?cache=shared", uri=True)
            else:
                self._local.conn = sqlite3.connect(self.db_path)
        return self._local.conn

    def _init_db(self):
        conn = self._get_conn()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS rules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL CHECK(source IN ('internal', 'external')),
                category TEXT NOT NULL DEFAULT '',
                rule TEXT NOT NULL,
                confidence REAL DEFAULT 0.5,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                active INTEGER DEFAULT 1
            )
        """)
        # 兼容旧表：如果 category 列不存在则添加
        try:
            conn.execute("SELECT category FROM rules LIMIT 0")
        except sqlite3.OperationalError:
            conn.execute("ALTER TABLE rules ADD COLUMN category TEXT NOT NULL DEFAULT ''")
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_rules_source_active
            ON rules(source, active)
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_rules_category
            ON rules(category)
        """)
        conn.commit()

    # === 双通道写入 ===

    def add_internal(self, rule: str, confidence: float = 0.6, category: str = ""):
        self._add("internal", rule, confidence, category)

    def add_external(self, rule: str, confidence: float = 0.8, category: str = ""):
        self._add("external", rule, confidence, category)

    def _add(self, source: str, rule: str, confidence: float, category: str = ""):
        now = time.time()
        conn = self._get_conn()
        existing = conn.execute(
            "SELECT id, confidence, source FROM rules WHERE rule = ?",
            (rule,)
        ).fetchone()
        if existing:
            if (source == "external" and existing[2] == "internal") or \
               (source == existing[2] and confidence > existing[1]):
                conn.execute(
                    "UPDATE rules SET confidence=?, source=?, category=?, updated_at=? WHERE id=?",
                    (confidence, source, category, now, existing[0]),
                )
        else:
            conn.execute(
                "INSERT INTO rules (source, category, rule, confidence, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?)",
                (source, category, rule, confidence, now, now),
            )
        conn.commit()

    # === 检索 ===

    def search(self, context: str, limit: int = 10) -> list[dict]:
        """关键词检索（LIKE 匹配），后续可升级向量检索"""
        conn = self._get_conn()
        words = [w for w in context.lower().split() if len(w) >= 2]
        if not words:
            return []

        # 构建 OR 查询，LIMIT 防爆炸
        placeholders = " OR ".join(["rule LIKE ?" for _ in words])
        params = [f"%{w}%" for w in words]
        rows = conn.execute(
            f"SELECT id, rule, confidence, source FROM rules "
            f"WHERE active=1 AND ({placeholders}) "
            f"ORDER BY source ASC, confidence DESC LIMIT ?",
            params + [limit],
        ).fetchall()

        return [
            {"id": r[0], "rule": r[1], "confidence": r[2], "source": r[3]}
            for r in rows
        ]

    def get_all_active(self) -> list[dict]:
        """获取所有活跃规则"""
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT id, rule, confidence, source, category FROM rules "
            "WHERE active=1 ORDER BY category, source, confidence DESC"
        ).fetchall()
        return [
            {"id": r[0], "rule": r[1], "confidence": r[2], "source": r[3], "category": r[4]}
            for r in rows
        ]

    def get_grouped(self) -> list[dict]:
        """按分类分组返回，每个分组含 category 名和规则列表"""
        conn = self._get_conn()
        rows = conn.execute(
            "SELECT category, rule, confidence, source FROM rules "
            "WHERE active=1 ORDER BY category, source, confidence DESC"
        ).fetchall()
        groups: dict[str, list] = {}
        order: list[str] = []
        for r in rows:
            cat = r[0] or "未分类"
            if cat not in groups:
                groups[cat] = []
                order.append(cat)
            groups[cat].append({
                "rule": r[1], "confidence": r[2], "source": r[3],
            })
        return [{"category": cat, "rules": groups[cat]} for cat in order]
