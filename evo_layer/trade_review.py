"""
交易复盘引擎 — SQLite 记录 + 定期分析。

优化点：连接复用（线程本地），避免每次操作 open/close。
"""

import json
import sqlite3
import threading
import time


class TradeReview:
    def __init__(self, db_path: str = "brocode_trades.db"):
        self.db_path = db_path
        self._local = threading.local()
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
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
            CREATE TABLE IF NOT EXISTS trades (
                id TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                price REAL NOT NULL,
                amount REAL NOT NULL,
                pnl REAL DEFAULT 0,
                strategy TEXT DEFAULT '',
                entry_reason TEXT DEFAULT '',
                exit_reason TEXT DEFAULT '',
                opened_at INTEGER,
                closed_at INTEGER,
                tags TEXT DEFAULT '[]'
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS daily_stats (
                date TEXT PRIMARY KEY,
                total_trades INTEGER DEFAULT 0,
                win_trades INTEGER DEFAULT 0,
                total_pnl REAL DEFAULT 0.0,
                win_rate REAL DEFAULT 0.0
            )
        """)
        conn.commit()

    async def record_trade(self, trade: dict):
        conn = self._get_conn()
        existing = conn.execute(
            "SELECT id FROM trades WHERE id = ?", (trade["id"],)
        ).fetchone()
        if existing:
            # 平仓更新：补 PnL、平仓时间、退出原因
            conn.execute("""
                UPDATE trades SET
                    pnl = COALESCE(?, pnl),
                    closed_at = COALESCE(?, closed_at),
                    exit_reason = COALESCE(?, exit_reason)
                WHERE id = ?
            """, (
                trade.get("pnl"), trade.get("closed_at"),
                trade.get("exit_reason", ""), trade["id"],
            ))
        else:
            # 开仓插入
            conn.execute("""
                INSERT INTO trades
                (id, symbol, side, price, amount, pnl, strategy,
                 entry_reason, exit_reason, opened_at, closed_at, tags)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                trade["id"], trade.get("symbol", ""),
                trade.get("side", ""), trade.get("price", 0),
                trade.get("amount", 0), trade.get("pnl", 0),
                trade.get("strategy", ""), trade.get("reason", ""),
                trade.get("exit_reason", ""), trade.get("opened_at"),
                trade.get("closed_at"),
                json.dumps(trade.get("tags", [])),
            ))
        conn.commit()

    async def review_session(self) -> dict:
        """分析最近亏损交易，提取规则"""
        conn = self._get_conn()
        losers = conn.execute("""
            SELECT symbol, strategy, entry_reason, pnl
            FROM trades WHERE pnl < 0
            ORDER BY closed_at DESC LIMIT 50
        """).fetchall()

        strategies: dict[str, list[float]] = {}
        for _, strategy, _, pnl in losers:
            strategies.setdefault(strategy, []).append(pnl)

        rules = []
        for strat, pnls in strategies.items():
            if len(pnls) >= 3 and (sum(pnls) / len(pnls)) < -0.01:
                rules.append(
                    f"策略 [{strat}] 近{len(pnls)}笔平均亏损 "
                    f"{sum(pnls)/len(pnls):.4f}，建议暂停或调整参数"
                )
        return {"rules": rules, "loser_count": len(losers)}

    async def get_stats(self, days: int = 7) -> dict:
        conn = self._get_conn()
        total = conn.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
        wins = conn.execute(
            "SELECT COUNT(*) FROM trades WHERE pnl > 0").fetchone()[0]
        total_pnl = conn.execute(
            "SELECT COALESCE(SUM(pnl), 0) FROM trades").fetchone()[0]
        win_rate = wins / total if total > 0 else 0
        return {"total_trades": total, "win_rate": win_rate, "total_pnl": total_pnl}
