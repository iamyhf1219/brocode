"""
Dashboard — FastAPI Web 面板。

路由：
- GET  /            → 单页 HTML 仪表盘
- GET  /api/state   → 完整状态 JSON（持仓/信号/成交/知识库）
- GET  /api/stream  → SSE 实时推送（仅推送变化摘要，2s 间隔）
"""

import asyncio
import json
import time as _time
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, StreamingResponse
from shared.app_state import AppState

app = FastAPI(title="BroCode Dashboard")
_app_state: AppState = None
_engine = None
_signal_queue: "asyncio.Queue | None" = None


def set_app_state(state: AppState, engine=None, signal_queue=None):
    global _app_state, _engine, _signal_queue
    _app_state = state
    _engine = engine
    _signal_queue = signal_queue


@app.get("/", response_class=HTMLResponse)
async def index():
    """主面板页面"""
    return HTMLResponse(DASHBOARD_HTML)


@app.get("/history", response_class=HTMLResponse)
async def history_page():
    """历史持仓分页"""
    return HTMLResponse(HISTORY_HTML)


def _get_current_price(symbol: str) -> float:
    """从 KlineEngine 获取 symbol 最新价"""
    if _engine is not None:
        closes = _engine.closes(symbol, "1m", 1)
        if closes:
            return closes[-1]
    return 0.0


def _enrich_position(sym: str, p) -> dict:
    """为持仓补充计算字段"""
    current_price = _get_current_price(sym)
    if current_price > 0 and p.entry_price > 0:
        if p.side == "long":
            unrealized_pnl = p.size * (current_price - p.entry_price)
            roi_pct = (current_price / p.entry_price - 1) * 100
        else:
            unrealized_pnl = p.size * (p.entry_price - current_price)
            roi_pct = (1 - current_price / p.entry_price) * 100
    else:
        unrealized_pnl = 0.0
        roi_pct = 0.0
    return {
        "side": p.side,
        "size": round(p.size, 6),
        "entry_price": p.entry_price,
        "stop_loss": p.stop_loss,
        "opened_at": p.opened_at,
        "open_reason": p.open_reason,
        "current_price": current_price,
        "unrealized_pnl": round(unrealized_pnl, 2),
        "roi_pct": round(roi_pct, 2),
        "margin": round(getattr(p, 'margin_locked', p.size * p.entry_price) or p.size * p.entry_price, 2),
        "leverage": f"{getattr(p, 'leverage', 1.0) or 1.0:.0f}x",
        "liquidation_price": None,
    }


def _paginate(items: list, page: int, size: int) -> dict:
    total = len(items)
    total_pages = max(1, (total + size - 1) // size)
    start = (page - 1) * size
    return {
        "items": items[start:start + size],
        "total": total,
        "page": page,
        "size": size,
        "total_pages": total_pages,
    }


@app.get("/api/state")
async def get_state(
    pos_page: int = Query(1),
    sig_page: int = Query(1),
    trade_page: int = Query(1),
    kb_page: int = Query(1),
    size: int = Query(10),
):
    """完整状态快照 API（分页）"""
    if _app_state is None:
        return {"error": "系统未就绪"}

    async with _app_state.lock:
        pos_list = [
            {"symbol": sym, **_enrich_position(sym, p)}
            for sym, p in _app_state.positions.items()
        ]
        sig_list = [
            {
                "symbol": s.symbol,
                "direction": s.direction,
                "confidence": round(s.confidence, 2),
                "strategy": s.strategy,
                "reason": s.reason,
            }
            for s in reversed(_app_state.signals)
        ]
        trade_list = list(reversed(_app_state.trades))
        kb_list = list(reversed(_app_state.kb_rules))

        portfolio = None
        if _app_state.latest_portfolio:
            p = _app_state.latest_portfolio
            portfolio = {
                "total_equity": round(p.total_equity, 2),
                "available_usdt": round(p.available_usdt, 2),
                "position_value": round(p.position_value, 2),
                "unrealized_pnl": round(p.unrealized_pnl, 2),
                "realized_pnl": round(p.daily_pnl - p.unrealized_pnl, 2),
                "daily_pnl": round(p.daily_pnl, 2),
                "daily_pnl_pct": round(p.daily_pnl_pct, 2),
            }

    return {
        "positions": _paginate(pos_list, pos_page, size),
        "signals": _paginate(sig_list, sig_page, size),
        "trades": _paginate(trade_list, trade_page, size),
        "kb_rules": _paginate(kb_list, kb_page, size),
        "portfolio": portfolio,
    }


@app.get("/api/portfolio")
async def get_portfolio(range: str = Query("1d")):
    """权益曲线历史数据 + 当前摘要"""
    if _app_state is None:
        return {"error": "system not ready"}

    range_map = {"1d": 86400, "7d": 604800, "30d": 2592000, "1y": 31536000}
    step_map = {"1d": 1, "7d": 5, "30d": 15, "1y": 60}

    async with _app_state.lock:
        history = list(_app_state.portfolio_history)
        summary = None
        if _app_state.latest_portfolio:
            p = _app_state.latest_portfolio
            summary = {
                "total_equity": round(p.total_equity, 2),
                "available_usdt": round(p.available_usdt, 2),
                "position_value": round(p.position_value, 2),
                "unrealized_pnl": round(p.unrealized_pnl, 2),
                "daily_pnl": round(p.daily_pnl, 2),
                "daily_pnl_pct": round(p.daily_pnl_pct, 2),
            }

    cutoff = _time.time() - range_map.get(range, 86400)
    step = step_map.get(range, 1)

    filtered = [s for s in history if s.timestamp >= cutoff]
    decimated = filtered[::step]

    return {
        "snapshots": [
            {"ts": s.timestamp, "equity": round(s.total_equity, 2)}
            for s in decimated
        ],
        "summary": summary,
    }


@app.get("/api/positions/history")
async def get_positions_history(page: int = Query(1), size: int = Query(20)):
    """已平仓历史（分页）"""
    if _app_state is None:
        return {"error": "system not ready"}
    async with _app_state.lock:
        closed = list(_app_state.closed_positions)
    closed.reverse()  # 最新在前
    total = len(closed)
    start = (page - 1) * size
    page_items = closed[start:start + size]
    return {
        "closed": [
            {
                "symbol": c.symbol,
                "side": c.side,
                "size": round(c.size, 6),
                "entry_price": c.entry_price,
                "exit_price": c.exit_price,
                "pnl": round(c.pnl, 2),
                "pnl_pct": round(c.pnl_pct, 2),
                "opened_at": c.opened_at,
                "closed_at": c.closed_at,
                "open_reason": c.open_reason,
                "strategy": c.strategy,
            }
            for c in page_items
        ],
        "total": total,
        "page": page,
        "size": size,
        "total_pages": max(1, (total + size - 1) // size),
    }


@app.get("/api/test-inject")
async def test_inject(symbol: str = "BTC/USDT", direction: str = "long"):
    """测试注入 — 模拟信号进 signal_queue，验证全链路信号→风控→执行→成交"""
    import asyncio as _asyncio
    from shared.message import Message, MsgType

    if _signal_queue is None:
        return {"error": "signal queue not wired"}

    msg = Message(
        type=MsgType.SIGNAL,
        payload={
            "symbol": symbol,
            "direction": direction,
            "confidence": 0.85,
            "strategy": "test_inject",
            "reason": f"手动测试注入 {direction} {symbol}",
        },
        source="dashboard",
    )
    await _signal_queue.put(msg)
    return {"ok": True, "injected": f"{direction} {symbol}"}


@app.get("/api/square/test")
async def test_square_heat():
    """测试注入 — 模拟 Square 热度数据到 AppState"""
    import time as _t
    if _app_state is None:
        return {"error": "系统未就绪"}
    test_data = {
        "BTC/USDT": {"score": 0.72, "mentions": 128, "bullish": 5.4, "bearish": 1.2, "timestamp": _t.time()},
        "ETH/USDT": {"score": 0.58, "mentions": 96, "bullish": 3.8, "bearish": 1.5, "timestamp": _t.time()},
        "SOL/USDT": {"score": -0.32, "mentions": 45, "bullish": 0.8, "bearish": 3.2, "timestamp": _t.time()},
        "BNB/USDT": {"score": 0.15, "mentions": 38, "bullish": 1.2, "bearish": 0.9, "timestamp": _t.time()},
        "DOGE/USDT": {"score": -0.65, "mentions": 32, "bullish": 0.3, "bearish": 4.1, "timestamp": _t.time()},
        "XRP/USDT": {"score": 0.41, "mentions": 25, "bullish": 2.1, "bearish": 0.7, "timestamp": _t.time()},
        "PEPE/USDT": {"score": 0.88, "mentions": 22, "bullish": 6.2, "bearish": 0.1, "timestamp": _t.time()},
        "ARB/USDT": {"score": -0.18, "mentions": 15, "bullish": 0.5, "bearish": 1.1, "timestamp": _t.time()},
    }
    async with _app_state.lock:
        _app_state.square_sentiments.update(test_data)
    return {"ok": True, "injected": len(test_data)}


@app.get("/api/debug")
async def debug():
    """调试端点 — 查看 KlineEngine 内部状态"""
    if _engine is None:
        return {"error": "engine not available"}
    info = {}
    for key in _engine._bars:
        bars = _engine._bars[key]
        info[key] = {
            "bars": len(bars),
            "warm": key in _engine._warm,
            "latest_close": bars[-1][4] if bars else None,
            "latest_ts": bars[-1][0] if bars else None,
        }
    return {"engine": info}


@app.get("/api/stream")
async def stream():
    """SSE 实时推送 — 状态变化时通知前端增量刷新"""
    async def event_stream():
        last_hash = ""
        while True:
            await asyncio.sleep(2)
            if _app_state is None:
                continue
            async with _app_state.lock:
                data = json.dumps({
                    "positions": len(_app_state.positions),
                    "signals": len(_app_state.signals),
                    "trades": len(_app_state.trades),
                    "kb_rules": len(_app_state.kb_rules),
                })
            # 仅状态变化时推送
            new_hash = str(hash(data))
            if new_hash != last_hash:
                last_hash = new_hash
                yield f"data: {data}\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/api/square/heat")
async def get_square_heat():
    """
    四维复合热度排名。
    维度: 广场情绪(30%) + 24H涨跌(25%) + 成交量爆发(25%) + 资金费率信号(20%)
    """
    if _app_state is None:
        return {"error": "系统未就绪"}

    async with _app_state.lock:
        sentiments_raw = dict(_app_state.square_sentiments)
        gainers = list(_app_state.top_gainers)
        funding_raw = dict(_app_state.funding_rates)

    # 归一化 symbol：广场数据 key 是 "BTC/USDT"，涨幅榜/费率 key 是 "BTC"
    sentiments: dict[str, dict] = {}
    for k, v in sentiments_raw.items():
        key = k.replace("/USDT", "") if "/USDT" in k else k
        sentiments[key] = v
    funding: dict[str, float] = {}
    for k, v in funding_raw.items():
        key = k.replace("/USDT", "") if "/USDT" in k else k
        funding[key] = v

    # 收集所有候选 symbol
    candidates: set[str] = set()
    candidates.update(sentiments.keys())
    for g in gainers:
        candidates.add(g["symbol"])
    candidates.update(funding.keys())

    if not candidates:
        return {"ranking": [], "updated": 0}

    # 构建 lookups
    gainer_map: dict[str, float] = {g["symbol"]: g["change_pct"] for g in gainers}
    funding_map: dict[str, float] = funding

    # 归一化辅助
    def _norm_max(vals: dict[str, float]) -> dict[str, float]:
        if not vals:
            return {}
        mx = max(abs(x) for x in vals.values())
        if mx == 0:
            return {k: 0.0 for k in vals}
        return {k: v / mx for k, v in vals.items()}

    # --- 维度1: 广场情绪分 (0-1) ---
    sentiment_raw: dict[str, float] = {}
    for sym in candidates:
        sd = sentiments.get(sym, {})
        mentions = sd.get("mentions", 0)
        score = sd.get("score", 0.0)
        sentiment_raw[sym] = mentions * abs(score)  # 提及多 + 情绪强 = 热度高
    sentiment_norm = _norm_max(sentiment_raw)

    # --- 维度2: 24H涨跌分 (0-1) ---
    price_raw: dict[str, float] = {}
    for sym in candidates:
        chg = gainer_map.get(sym, 0.0)
        price_raw[sym] = max(chg, 0.0)  # 只看涨幅，跌幅不贡献热度
    price_norm = _norm_max(price_raw)

    # --- 维度3: 成交量爆发 (0-1) ---
    vol_surge: dict[str, float] = {}
    if _engine:
        for sym in candidates:
            try:
                vols = _engine.volumes(sym + "/USDT", "15m", 35)
                if len(vols) >= 10:
                    recent = sum(vols[-3:]) / 3 if vols[-3:] else 1
                    avg = sum(vols[:-3]) / (len(vols) - 3) if len(vols) > 3 else 1
                    surge = recent / avg if avg > 0 else 1.0
                    vol_surge[sym] = min(surge, 3.0)  # cap at 3x
                else:
                    vol_surge[sym] = 1.0
            except Exception:
                vol_surge[sym] = 1.0
    else:
        vol_surge = {sym: 1.0 for sym in candidates}
    vol_norm = _norm_max(vol_surge)

    # --- 维度4: 资金费率信号 (0-1) ---
    # 极端负费率 → 空头拥挤 → 潜在轧空 → 看涨信号高分
    # 极端正费率 → 多头拥挤 → 潜在踩踏 → 低分
    funding_score: dict[str, float] = {}
    for sym in candidates:
        rate = funding_map.get(sym, 0.0)
        # 费率在 -1% 到 +0.2% 之间是健康范围
        # 负费率越大 → 信号越强 (轧空机会)
        if rate < -0.5:
            funding_score[sym] = min(1.0, abs(rate) / 2.0)  # -2% → 1.0
        elif rate < 0:
            funding_score[sym] = 0.3 + abs(rate) * 0.5  # mild negative
        elif rate < 0.5:
            funding_score[sym] = 0.5  # neutral
        else:
            funding_score[sym] = max(0.0, 0.5 - rate * 0.5)  # positive rate → penalty
    funding_norm = _norm_max(funding_score)

    # --- 综合评分 ---
    composite: list[dict] = []
    for sym in candidates:
        s = round(sentiment_norm.get(sym, 0), 3)
        p = round(price_norm.get(sym, 0), 3)
        v = round(vol_norm.get(sym, 0), 3)
        f = round(funding_norm.get(sym, 0), 3)
        total = round(s * 0.30 + p * 0.25 + v * 0.25 + f * 0.20, 4)
        if total > 0:
            composite.append({
                "symbol": sym,
                "total": total,
                "sentiment": s,
                "price_score": p,
                "vol_surge": v,
                "funding_signal": f,
                "change_pct": gainer_map.get(sym, 0),
                "funding_rate": funding_map.get(sym, 0),
                "mentions": sentiments.get(sym, {}).get("mentions", 0),
                "sq_score": sentiments.get(sym, {}).get("score", 0),
            })

    composite.sort(key=lambda x: x["total"], reverse=True)
    top10 = composite[:10]

    return {
        "updated": int(_time.time()),
        "ranking": top10,
    }


# ============================================================
# 策略规则板 API
# ============================================================

@app.get("/api/strategy/rules")
async def get_strategy_rules():
    """获取所有策略规则"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        rules = list(_app_state.strategy_rules)
    return {
        "rules": [
            {
                "id": r.id,
                "name": r.name,
                "category": r.category,
                "condition": r.condition,
                "action": r.action,
                "confidence_modifier": r.confidence_modifier,
                "source": r.source,
                "source_detail": r.source_detail,
                "enabled": r.enabled,
                "created_at": r.created_at,
                "success_count": r.success_count,
                "fail_count": r.fail_count,
            }
            for r in rules
        ],
        "total": len(rules),
    }


@app.post("/api/strategy/toggle/{rule_id}")
async def toggle_strategy_rule(rule_id: str):
    """切换策略规则启用状态"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        for r in _app_state.strategy_rules:
            if r.id == rule_id:
                r.enabled = not r.enabled
                return {"ok": True, "rule_id": rule_id, "enabled": r.enabled}
    return {"error": "规则不存在"}


# ============================================================
# 交易复盘 API
# ============================================================

@app.get("/api/review/records")
async def get_review_records(page: int = Query(1), size: int = Query(10)):
    """获取复盘记录（分页）"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        records = list(_app_state.review_records)
    records.reverse()
    total = len(records)
    start = (page - 1) * size
    page_items = records[start:start + size]
    return {
        "records": [
            {
                "id": r.id,
                "trade_id": r.trade_id,
                "symbol": r.symbol,
                "side": r.side,
                "strategy": r.strategy,
                "entry_price": r.entry_price,
                "exit_price": r.exit_price,
                "actual_pnl": round(r.actual_pnl, 2),
                "actual_pnl_pct": round(r.actual_pnl_pct, 2),
                "holding_minutes": r.holding_minutes,
                "mfe_pct": round(r.mfe_pct * 100, 2),
                "mae_pct": round(r.mae_pct * 100, 2),
                "capture_ratio": round(r.capture_ratio * 100, 1),
                "entry_score": r.entry_timing_score,
                "exit_score": r.exit_timing_score,
                "stop_hit": r.stop_loss_hit,
                "stop_recovery": r.stop_loss_recovery,
                "grade": r.grade,
                "strengths": r.strengths,
                "weaknesses": r.weaknesses,
                "improvement": r.improvement_rule,
                "created_at": r.created_at,
            }
            for r in page_items
        ],
        "total": total,
        "page": page,
        "size": size,
        "total_pages": max(1, (total + size - 1) // size),
    }


@app.get("/api/review/stats")
async def get_review_stats():
    """复盘统计数据（含策略级警告）"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    from evo_layer.review_board import ReviewBoard
    rb = ReviewBoard.__new__(ReviewBoard)
    rb.app_state = _app_state
    result = rb.get_stats()
    result["warnings"] = list(_app_state.review_warnings)
    return result


@app.get("/api/top-gainers")
async def get_top_gainers():
    """获取全市场涨幅榜 top 10"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        gainers = list(_app_state.top_gainers)
    return {"gainers": gainers, "updated": gainers[0].get("_fetched_at", 0) if gainers else 0}


@app.get("/api/top-mainstream")
async def get_top_mainstream():
    """获取主流币合约涨幅榜 top 10"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        mainstream = list(_app_state.top_mainstream)
    return {"gainers": mainstream, "updated": mainstream[0].get("_fetched_at", 0) if mainstream else 0}


@app.get("/api/kb/rules")
async def get_kb_rules(page: int = Query(1), size: int = Query(20)):
    """知识库规则（分页 + 分组）"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        rules = list(reversed(_app_state.kb_rules))
        groups = list(_app_state.kb_groups)
    total = len(rules)
    start = (page - 1) * size
    return {
        "items": rules[start:start + size],
        "total": total, "page": page, "total_pages": max(1, (total + size - 1) // size),
        "groups": groups,
    }


@app.get("/api/trades/list")
async def get_trades_list(page: int = Query(1), size: int = Query(20)):
    """成交明细（分页）"""
    if _app_state is None:
        return {"error": "系统未就绪"}
    async with _app_state.lock:
        trades = list(reversed(_app_state.trades))
    total = len(trades)
    start = (page - 1) * size
    return {
        "items": [
            {
                "side": t.get("side", ""),
                "symbol": t.get("symbol", ""),
                "amount": t.get("amount", 0),
                "price": t.get("price", 0),
                "timestamp": t.get("timestamp", 0),
            }
            for t in trades[start:start + size]
        ],
        "total": total, "page": page, "total_pages": max(1, (total + size - 1) // size),
    }


# ============================================================
# 页面路由
# ============================================================

@app.get("/strategy", response_class=HTMLResponse)
async def strategy_page():
    """策略规则板页面 — 内嵌数据，首屏即渲染"""
    import json as _json

    rules_data = []
    if _app_state is not None:
        async with _app_state.lock:
            rules_data = [
                {
                    "id": r.id, "name": r.name, "category": r.category,
                    "condition": r.condition, "action": r.action,
                    "confidence_modifier": r.confidence_modifier,
                    "source": r.source, "source_detail": r.source_detail,
                    "enabled": r.enabled, "created_at": r.created_at,
                    "success_count": r.success_count, "fail_count": r.fail_count,
                }
                for r in _app_state.strategy_rules
            ]

    html = STRATEGY_HTML.replace(
        "/* __RULES_DATA_PLACEHOLDER__ */",
        _json.dumps(rules_data, ensure_ascii=False),
    )
    return HTMLResponse(html, headers={"Cache-Control": "no-cache, no-store, must-revalidate"})


@app.get("/review", response_class=HTMLResponse)
async def review_page():
    """交易复盘页面"""
    return HTMLResponse(REVIEW_HTML)


@app.get("/kb", response_class=HTMLResponse)
async def kb_page():
    """知识库规则页面"""
    return HTMLResponse(KB_HTML)


@app.get("/trades", response_class=HTMLResponse)
async def trades_page():
    """成交明细页面"""
    return HTMLResponse(TRADES_HTML)


# ============================================================
# 单页 HTML 仪表盘
# ============================================================

HISTORY_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>历史持仓 · BroCode</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0d1117; color: #c9d1d9; font: 13px 'SF Mono', 'Cascadia Code', Consolas, monospace; padding: 20px; }
  a { color: #58a6ff; text-decoration: none; }
  a:hover { text-decoration: underline; }
  .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; max-width: 1400px; margin-left: auto; margin-right: auto; }
  .header h1 { font-size: 18px; color: #e6edf3; }
  .header .back { font-size: 12px; }
  .container { max-width: 1400px; margin: 0 auto; }
  .summary { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 12px 20px; margin-bottom: 16px; display: flex; gap: 32px; font-size: 12px; }
  .summary .stat .label { color: #8b949e; }
  .summary .stat .value { color: #e6edf3; font-weight: bold; font-size: 15px; }
  table { width: 100%; border-collapse: collapse; background: #161b22; border: 1px solid #30363d; border-radius: 8px; overflow: hidden; }
  th { color: #8b949e; font-weight: normal; font-size: 10px; text-transform: uppercase; letter-spacing: 1px; padding: 10px 12px; border-bottom: 1px solid #30363d; text-align: left; white-space: nowrap; }
  th.right { text-align: right; }
  td { padding: 8px 12px; border-bottom: 1px solid #21262d; font-size: 12px; white-space: nowrap; }
  tr:hover { background: #1c2128; }
  .long { color: #3fb950; }
  .short { color: #f85149; }
  .positive { color: #3fb950; }
  .negative { color: #f85149; }
  .pagination { display: flex; justify-content: center; align-items: center; gap: 16px; margin-top: 20px; font-size: 13px; }
  .pagination button { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 20px; border-radius: 4px; cursor: pointer; font-family: inherit; font-size: 12px; }
  .pagination button:hover { background: #30363d; }
  .pagination button:disabled { opacity: 0.4; cursor: default; }
  .pagination .info { color: #8b949e; }
  .empty { text-align: center; padding: 40px; color: #8b949e; }
  .reason { max-width: 200px; overflow: hidden; text-overflow: ellipsis; color: #8b949e; font-size: 11px; }
</style>
</head>
<body>
<div class="header">
  <h1>历史持仓</h1>
  <a href="/" class="back">← 返回面板</a>
</div>
<div class="container">
  <div class="summary">
    <div class="stat"><div class="label">总平仓笔数</div><div class="value" id="hist-total">--</div></div>
    <div class="stat"><div class="label">总盈亏</div><div class="value" id="hist-total-pnl">--</div></div>
    <div class="stat"><div class="label">胜率</div><div class="value" id="hist-winrate">--</div></div>
  </div>
  <table>
    <thead>
      <tr>
        <th>#</th>
        <th>交易对</th>
        <th>方向</th>
        <th>数量</th>
        <th>入场价</th>
        <th>出场价</th>
        <th class="right">PnL</th>
        <th class="right">PnL%</th>
        <th>策略</th>
        <th>开仓原因</th>
        <th>开仓时间</th>
        <th>平仓时间</th>
      </tr>
    </thead>
    <tbody id="hist-tbody">
      <tr><td colspan="12" class="empty">加载中...</td></tr>
    </tbody>
  </table>
  <div class="pagination">
    <button id="btn-prev" onclick="goPage(currentPage-1)" disabled>上一页</button>
    <span class="info" id="page-info">--</span>
    <button id="btn-next" onclick="goPage(currentPage+1)" disabled>下一页</button>
  </div>
</div>
<script>
var currentPage = 1;
var totalPages = 1;
var size = 20;

function fmtTime(ts) {
  if (!ts) return '--';
  return new Date(ts * 1000).toLocaleString('zh-CN');
}

function fmtPrice(p) {
  if (p === undefined || p === null) return '--';
  if (p === 0) return '0';
  if (Math.abs(p) >= 1) return p.toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 8});
  return p.toFixed(8).replace(/(\\.[0-9]*?)0+$/, '$1').replace(/\\.$/, '');
}

async function loadPage(p) {
  var res = await fetch('/api/positions/history?page=' + p + '&size=' + size);
  var data = await res.json();
  if (data.error) return;

  totalPages = data.total_pages;
  currentPage = data.page;

  document.getElementById('hist-total').textContent = data.total;
  document.getElementById('page-info').textContent = '第 ' + currentPage + ' 页 / 共 ' + totalPages + ' 页（' + data.total + ' 笔）';
  document.getElementById('btn-prev').disabled = currentPage <= 1;
  document.getElementById('btn-next').disabled = currentPage >= totalPages;

  var rows = data.closed || [];
  if (rows.length === 0) {
    document.getElementById('hist-tbody').innerHTML = '<tr><td colspan="12" class="empty">暂无历史持仓</td></tr>';
    document.getElementById('hist-total-pnl').textContent = '--';
    document.getElementById('hist-winrate').textContent = '--';
    return;
  }

  // 汇总
  var totalPnl = rows.reduce(function(s, r) { return s + (r.pnl || 0); }, 0);
  var wins = rows.filter(function(r) { return r.pnl > 0; }).length;
  var pnlEl = document.getElementById('hist-total-pnl');
  pnlEl.textContent = (totalPnl >= 0 ? '+' : '') + '$' + Math.abs(totalPnl).toLocaleString();
  pnlEl.className = 'value ' + (totalPnl >= 0 ? 'positive' : 'negative');
  var wrEl = document.getElementById('hist-winrate');
  wrEl.textContent = (wins / rows.length * 100).toFixed(1) + '%';
  wrEl.className = 'value ' + (wins >= rows.length / 2 ? 'positive' : 'negative');

  var startNum = (currentPage - 1) * size;
  document.getElementById('hist-tbody').innerHTML = rows.map(function(r, i) {
    var num = startNum + i + 1;
    var sideClass = r.side === 'long' ? 'long' : 'short';
    var pnlClass = r.pnl >= 0 ? 'positive' : 'negative';
    var pnlSign = r.pnl >= 0 ? '+' : '';
    var pnlPctSign = r.pnl_pct >= 0 ? '+' : '';
    return '<tr>'
      + '<td style="color:#8b949e">' + num + '</td>'
      + '<td style="color:#e6edf3;font-weight:bold">' + r.symbol + '</td>'
      + '<td class="' + sideClass + '">' + r.side.toUpperCase() + '</td>'
      + '<td>' + r.size + '</td>'
      + '<td>$' + fmtPrice(r.entry_price) + '</td>'
      + '<td>$' + fmtPrice(r.exit_price) + '</td>'
      + '<td class="' + pnlClass + '" style="text-align:right">' + pnlSign + '$' + Math.abs(r.pnl).toLocaleString() + '</td>'
      + '<td class="' + pnlClass + '" style="text-align:right">' + pnlPctSign + r.pnl_pct.toFixed(2) + '%</td>'
      + '<td>' + (r.strategy || '--') + '</td>'
      + '<td class="reason">' + (r.open_reason || '--') + '</td>'
      + '<td style="color:#8b949e;font-size:11px">' + fmtTime(r.opened_at) + '</td>'
      + '<td style="color:#8b949e;font-size:11px">' + fmtTime(r.closed_at) + '</td>'
      + '</tr>';
  }).join('');
}

function goPage(p) {
  if (p < 1 || p > totalPages) return;
  loadPage(p);
}

loadPage(1);
</script>
</body>
</html>"""

STRATEGY_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>交易策略 · BroCode</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0d1117; color: #c9d1d9; font: 13px 'SF Mono', 'Cascadia Code', Consolas, monospace; padding: 20px; }
  a { color: #58a6ff; text-decoration: none; }
  .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; max-width: 1400px; margin-left: auto; margin-right: auto; }
  .header h1 { font-size: 18px; color: #e6edf3; }
  .nav-btn { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 16px; border-radius: 6px; cursor: pointer; font-family: inherit; font-size: 12px; text-decoration: none; display: inline-block; transition: background 0.2s, border-color 0.2s; }
  .nav-btn:hover { background: #30363d; border-color: #58a6ff; color: #58a6ff; }
  .container { max-width: 1400px; margin: 0 auto; }
  table { width: 100%; border-collapse: collapse; background: #161b22; border: 1px solid #30363d; border-radius: 8px; overflow: hidden; }
  th { color: #8b949e; font-weight: normal; font-size: 10px; text-transform: uppercase; letter-spacing: 1px; padding: 10px 12px; border-bottom: 1px solid #30363d; text-align: left; white-space: nowrap; }
  td { padding: 8px 12px; border-bottom: 1px solid #21262d; font-size: 12px; }
  tr:hover { background: #1c2128; }
  .cat-badge { display: inline-block; padding: 1px 8px; border-radius: 3px; font-size: 10px; font-weight: bold; }
  .cat-entry { background: #3fb95022; color: #3fb950; }
  .cat-exit { background: #f8514922; color: #f85149; }
  .cat-sizing { background: #58a6ff22; color: #58a6ff; }
  .cat-stop_loss { background: #d2992222; color: #d29922; }
  .cat-filter { background: #a371f722; color: #a371f7; }
  .src-badge { display: inline-block; padding: 1px 6px; border-radius: 3px; font-size: 10px; }
  .src-initial { background: #21262d; color: #8b949e; }
  .src-review { background: #d2992222; color: #d29922; }
  .src-knowledge { background: #a371f722; color: #a371f7; }
  .toggle-btn { padding: 4px 12px; border-radius: 4px; border: 1px solid #30363d; cursor: pointer; font-family: inherit; font-size: 11px; }
  .toggle-on { background: #3fb95022; color: #3fb950; border-color: #3fb95044; }
  .toggle-off { background: #21262d; color: #484f58; }
  .stats { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 12px 20px; margin-bottom: 16px; display: flex; gap: 32px; font-size: 12px; }
  .stats .stat .label { color: #8b949e; }
  .stats .stat .value { color: #e6edf3; font-weight: bold; font-size: 15px; }
  .condition { color: #8b949e; font-size: 11px; max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .action { max-width: 320px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
</style>
</head>
<body>
<div class="header">
  <a href="/" class="nav-btn">← 仪表盘</a>
  <h1>交易策略板</h1>
  <div style="display:flex;gap:8px">
    <a href="/review" class="nav-btn">复盘板</a>
  </div>
</div>
<div class="container">
  <div class="stats">
    <div class="stat"><div class="label">总规则数</div><div class="value" id="st-total">--</div></div>
    <div class="stat"><div class="label">启用数</div><div class="value" id="st-enabled">--</div></div>
    <div class="stat"><div class="label">来源复盘</div><div class="value" id="st-review">--</div></div>
  </div>
  <table>
    <thead>
      <tr><th>类型</th><th>名称</th><th>触发条件</th><th>执行动作</th><th>来源</th><th>胜/败</th><th>状态</th></tr>
    </thead>
    <tbody id="st-tbody"></tbody>
  </table>
</div>
<script type="application/json" id="rules-data">
/* __RULES_DATA_PLACEHOLDER__ */
</script>
<div id="debug-banner" style="background:#f8514922;border:1px solid #f8514944;border-radius:6px;padding:8px 16px;margin-bottom:12px;font-size:12px;display:none"></div>
<script>
console.log('[策略板] 页面加载');
var CAT_LABELS = {entry:'入场',exit:'出场',sizing:'仓位',stop_loss:'止损',filter:'过滤'};
var SRC_LABELS = {initial:'初始',review:'复盘',knowledge:'知识库'};

function escapeHtml(str) {
  var div = document.createElement('div');
  div.appendChild(document.createTextNode(str));
  return div.innerHTML;
}

function renderRules(rules) {
  if (!Array.isArray(rules)) { console.log('[策略板] 非数组:', typeof rules); return; }
  console.log('[策略板] 渲染 ' + rules.length + ' 条规则');
  document.getElementById('st-total').textContent = rules.length;
  document.getElementById('st-enabled').textContent = rules.filter(function(r){return r.enabled;}).length;
  document.getElementById('st-review').textContent = rules.filter(function(r){return r.source==='review';}).length;
  if (!rules.length) {
    document.getElementById('st-tbody').innerHTML = '<tr><td colspan="7" style="text-align:center;color:#f85149;padding:40px">无策略规则 — 如bot刚启动请稍后刷新</td></tr>';
    return;
  }
  document.getElementById('st-tbody').innerHTML = rules.map(function(r){
    return '<tr>'
      + '<td><span class="cat-badge cat-' + escapeHtml(r.category) + '">' + escapeHtml(CAT_LABELS[r.category]||r.category) + '</span></td>'
      + '<td style="color:#e6edf3;font-weight:bold">' + escapeHtml(r.name) + '</td>'
      + '<td class="condition" title="' + escapeHtml(r.condition) + '">' + escapeHtml(r.condition) + '</td>'
      + '<td class="action" title="' + escapeHtml(r.action) + '">' + escapeHtml(r.action) + '</td>'
      + '<td><span class="src-badge src-' + escapeHtml(r.source) + '">' + escapeHtml(SRC_LABELS[r.source]||r.source) + (r.source_detail?' · '+escapeHtml(r.source_detail):'') + '</span></td>'
      + '<td style="font-size:11px"><span style="color:#3fb950">' + r.success_count + 'W</span> / <span style="color:#f85149">' + r.fail_count + 'L</span></td>'
      + '<td><button class="toggle-btn ' + (r.enabled?'toggle-on':'toggle-off') + '" data-id="' + escapeHtml(r.id) + '">' + (r.enabled?'启用':'禁用') + '</button></td>'
      + '</tr>';
  }).join('');
}

// 点击事件委托 — 处理 toggle 按钮
document.getElementById('st-tbody').addEventListener('click', function(e) {
  var btn = e.target.closest('.toggle-btn');
  if (btn) toggleRule(btn.getAttribute('data-id'));
});

// 方式1: 嵌入数据
try {
  var raw = document.getElementById('rules-data').textContent.trim();
  if (raw) {
    var embedded = JSON.parse(raw);
    console.log('[策略板] 嵌入数据成功: ' + embedded.length + ' 条');
    renderRules(embedded);
  } else {
    console.log('[策略板] 嵌入为空, 走API');
    fetch('/api/strategy/rules?t=' + Date.now()).then(function(res){return res.json();}).then(function(data){
      if (data.rules) renderRules(data.rules);
    });
  }
} catch(e) {
  console.log('[策略板] 嵌入解析失败: ' + e.message + ', 走API');
  fetch('/api/strategy/rules?t=' + Date.now()).then(function(res){return res.json();}).then(function(data){
    if (data.rules) renderRules(data.rules);
  });
}

async function toggleRule(id) {
  var res = await fetch('/api/strategy/toggle/' + id, {method:'POST'});
  var data = await res.json();
  if (data.ok) {
    var rules2 = await fetch('/api/strategy/rules?t=' + Date.now());
    var fresh = await rules2.json();
    if (!fresh.error) renderRules(fresh.rules || []);
  }
}
</script>
</body>
</html>"""

REVIEW_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>交易复盘 · BroCode</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0d1117; color: #c9d1d9; font: 13px 'SF Mono', 'Cascadia Code', Consolas, monospace; padding: 20px; }
  a { color: #58a6ff; text-decoration: none; }
  .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; max-width: 1400px; margin-left: auto; margin-right: auto; }
  .header h1 { font-size: 18px; color: #e6edf3; }
  .nav-btn { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 16px; border-radius: 6px; cursor: pointer; font-family: inherit; font-size: 12px; text-decoration: none; display: inline-block; transition: background 0.2s, border-color 0.2s; }
  .nav-btn:hover { background: #30363d; border-color: #58a6ff; color: #58a6ff; }
  .container { max-width: 1400px; margin: 0 auto; }
  .stats { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 12px 20px; margin-bottom: 16px; display: flex; gap: 32px; font-size: 12px; flex-wrap: wrap; }
  .stats .stat .label { color: #8b949e; }
  .stats .stat .value { color: #e6edf3; font-weight: bold; font-size: 15px; }
  .grade-bar { display: flex; gap: 4px; margin: 8px 0; }
  .grade-bar .g { flex: 1; height: 20px; border-radius: 3px; display: flex; align-items: center; justify-content: center; font-size: 11px; font-weight: bold; }
  .g-A { background: #3fb95044; color: #3fb950; }
  .g-B { background: #58a6ff44; color: #58a6ff; }
  .g-C { background: #d2992244; color: #d29922; }
  .g-D { background: #f0883e44; color: #f0883e; }
  .g-F { background: #f8514944; color: #f85149; }
  table { width: 100%; border-collapse: collapse; background: #161b22; border: 1px solid #30363d; border-radius: 8px; overflow: hidden; }
  th { color: #8b949e; font-weight: normal; font-size: 10px; text-transform: uppercase; letter-spacing: 1px; padding: 10px 12px; border-bottom: 1px solid #30363d; text-align: left; white-space: nowrap; }
  td { padding: 8px 12px; border-bottom: 1px solid #21262d; font-size: 12px; white-space: nowrap; }
  tr:hover { background: #1c2128; }
  .long { color: #3fb950; } .short { color: #f85149; }
  .positive { color: #3fb950; } .negative { color: #f85149; }
  .grade-A { color: #3fb950; font-weight: bold; }
  .grade-B { color: #58a6ff; font-weight: bold; }
  .grade-C { color: #d29922; font-weight: bold; }
  .grade-D { color: #f0883e; font-weight: bold; }
  .grade-F { color: #f85149; font-weight: bold; }
  .pagination { display: flex; justify-content: center; align-items: center; gap: 16px; margin-top: 20px; font-size: 13px; }
  .pagination button { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 20px; border-radius: 4px; cursor: pointer; font-family: inherit; font-size: 12px; }
  .pagination button:hover { background: #30363d; }
  .pagination button:disabled { opacity: 0.4; cursor: default; }
  .pagination .info { color: #8b949e; }
  .improve { max-width: 300px; overflow: hidden; text-overflow: ellipsis; color: #d29922; font-size: 11px; }
  .weakness-tag { display: inline-block; background: #f8514922; color: #f85149; padding: 0 4px; border-radius: 2px; font-size: 10px; margin: 1px; }
</style>
</head>
<body>
<div class="header">
  <a href="/" class="nav-btn">← 仪表盘</a>
  <h1>交易复盘</h1>
  <div style="display:flex;gap:8px">
    <a href="/strategy" class="nav-btn">策略板</a>
  </div>
</div>
<div class="container">
  <div class="stats">
    <div class="stat"><div class="label">复盘总数</div><div class="value" id="rv-total">--</div></div>
    <div class="stat"><div class="label">平均捕获率</div><div class="value" id="rv-avg-capture">--</div></div>
    <div class="stat"><div class="label">胜率</div><div class="value" id="rv-winrate">--</div></div>
    <div class="stat"><div class="label">累计PnL</div><div class="value" id="rv-total-pnl">--</div></div>
    <div style="flex-basis:100%">
      <div class="grade-bar" id="rv-grade-bar"></div>
    </div>
    <div style="flex-basis:100%; font-size:11px; color:#8b949e">
      常见弱点: <span id="rv-top-weak"></span>
    </div>
    <div id="rv-warnings" style="flex-basis:100%; display:none"></div>
  </div>
  <table>
    <thead>
      <tr><th>评级</th><th>交易对</th><th>方向</th><th>PnL</th><th>入场分</th><th>出场分</th><th>捕获率</th><th>MFE%</th><th>MAE%</th><th>弱点</th><th>改进建议</th></tr>
    </thead>
    <tbody id="rv-tbody"></tbody>
  </table>
  <div class="pagination">
    <button id="btn-prev" onclick="rvGoPage(rvPage-1)">上一页</button>
    <span class="info" id="rv-page-info">--</span>
    <button id="btn-next" onclick="rvGoPage(rvPage+1)">下一页</button>
  </div>
</div>
<script>
var rvPage = 1, rvTotalPages = 1, rvSize = 10;

async function rvLoadStats() {
  var res = await fetch('/api/review/stats');
  var data = await res.json();
  if (data.error || !data.total) return;
  document.getElementById('rv-total').textContent = data.total;
  document.getElementById('rv-avg-capture').textContent = (data.avg_capture_ratio*100).toFixed(0) + '%';
  document.getElementById('rv-winrate').textContent = (data.win_rate*100).toFixed(1) + '%';
  var pnlEl = document.getElementById('rv-total-pnl');
  pnlEl.textContent = (data.total_pnl>=0?'+':'') + '$' + Math.abs(data.total_pnl).toLocaleString();
  pnlEl.className = 'value ' + (data.total_pnl>=0?'positive':'negative');
  var grades = data.grades || {};
  var total = data.total || 1;
  document.getElementById('rv-grade-bar').innerHTML = ['A','B','C','D','F'].map(function(g){
    var pct = Math.round((grades[g]||0)/total*100);
    return '<div class="g g-' + g + '" style="flex-basis:' + Math.max(pct,5) + '%">' + g + ' ' + (grades[g]||0) + '</div>';
  }).join('');
  document.getElementById('rv-top-weak').textContent = (data.top_weaknesses||[]).slice(0,3).join(' / ') || '暂无';
  var warns = data.warnings || [];
  var warnEl = document.getElementById('rv-warnings');
  if (warns.length) {
    warnEl.style.display = 'block';
    warnEl.style.background = '#f8514922';
    warnEl.style.border = '1px solid #f8514944';
    warnEl.style.borderRadius = '6px';
    warnEl.style.padding = '8px 12px';
    warnEl.style.marginTop = '8px';
    warnEl.style.color = '#f85149';
    warnEl.innerHTML = '<b>策略警告</b><br>' + warns.map(function(w){ return '· ' + w; }).join('<br>');
  } else {
    warnEl.style.display = 'none';
  }
}

async function rvLoadPage(p) {
  var res = await fetch('/api/review/records?page=' + p + '&size=' + rvSize);
  var data = await res.json();
  if (data.error) return;
  rvTotalPages = data.total_pages; rvPage = data.page;
  document.getElementById('rv-page-info').textContent = '第' + rvPage + '页 / 共' + rvTotalPages + '页（' + data.total + '笔）';
  document.getElementById('btn-prev').disabled = rvPage <= 1;
  document.getElementById('btn-next').disabled = rvPage >= rvTotalPages;
  var records = data.records || [];
  document.getElementById('rv-tbody').innerHTML = records.length ? records.map(function(r){
    var pnlClass = r.actual_pnl >= 0 ? 'positive' : 'negative';
    var pnlSign = r.actual_pnl >= 0 ? '+' : '';
    var sideClass = r.side === 'long' ? 'long' : 'short';
    return '<tr>'
      + '<td><span class="grade-' + r.grade + '">' + r.grade + '</span></td>'
      + '<td style="color:#e6edf3;font-weight:bold">' + r.symbol + '</td>'
      + '<td class="' + sideClass + '">' + r.side.toUpperCase() + '</td>'
      + '<td class="' + pnlClass + '">' + pnlSign + '$' + Math.abs(r.actual_pnl).toLocaleString() + ' (' + (r.actual_pnl_pct>=0?'+':'') + r.actual_pnl_pct.toFixed(2) + '%)</td>'
      + '<td>' + r.entry_score.toFixed(1) + '</td>'
      + '<td>' + r.exit_score.toFixed(1) + '</td>'
      + '<td>' + r.capture_ratio.toFixed(0) + '%</td>'
      + '<td class="positive">' + (r.mfe_pct>=0?'+':'') + r.mfe_pct.toFixed(2) + '%</td>'
      + '<td class="negative">' + r.mae_pct.toFixed(2) + '%</td>'
      + '<td>' + (r.weaknesses||[]).slice(0,2).map(function(w){return '<span class="weakness-tag">' + w.substring(0,15) + '</span>';}).join('') + '</td>'
      + '<td class="improve">' + (r.improvement || '--') + '</td>'
      + '</tr>';
  }).join('') : '<tr><td colspan="11" style="text-align:center;color:#484f58;padding:40px">暂无复盘记录</td></tr>';
}

function rvGoPage(p) {
  if (p < 1 || p > rvTotalPages) return;
  rvLoadPage(p);
}

rvLoadStats();
rvLoadPage(1);
</script>
</body>
</html>"""

KB_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>知识库 · BroCode</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0d1117; color: #c9d1d9; font: 13px 'SF Mono', 'Cascadia Code', Consolas, monospace; padding: 20px; }
  a { color: #58a6ff; text-decoration: none; }
  .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; max-width: 1400px; margin-left: auto; margin-right: auto; }
  .header h1 { font-size: 18px; color: #e6edf3; }
  .nav-btn { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 16px; border-radius: 6px; cursor: pointer; font-family: inherit; font-size: 12px; text-decoration: none; display: inline-block; transition: background 0.2s, border-color 0.2s; }
  .nav-btn:hover { background: #30363d; border-color: #58a6ff; color: #58a6ff; }
  .container { max-width: 1400px; margin: 0 auto; }
  .stats { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 12px 20px; margin-bottom: 16px; display: flex; gap: 32px; font-size: 12px; }
  .stats .stat .label { color: #8b949e; }
  .stats .stat .value { color: #e6edf3; font-weight: bold; font-size: 15px; }
  .cat-section { background: #161b22; border: 1px solid #30363d; border-radius: 8px; margin-bottom: 12px; overflow: hidden; }
  .cat-header { display: flex; justify-content: space-between; align-items: center; padding: 12px 16px; background: #1c2128; border-bottom: 1px solid #30363d; cursor: pointer; }
  .cat-header:hover { background: #21262d; }
  .cat-title { font-size: 14px; font-weight: bold; color: #e6edf3; }
  .cat-count { color: #8b949e; font-size: 11px; }
  .cat-body { padding: 8px 0; }
  .cat-body.collapsed { display: none; }
  .rule-row { display: flex; align-items: center; padding: 6px 16px; border-bottom: 1px solid #21262d; font-size: 12px; }
  .rule-row:last-child { border-bottom: none; }
  .rule-num { color: #484f58; width: 28px; text-align: right; margin-right: 12px; flex-shrink: 0; }
  .rule-text { color: #c9d1d9; flex: 1; }
  .rule-conf { color: #58a6ff; font-size: 10px; margin-left: 8px; flex-shrink: 0; }
</style>
</head>
<body>
<div class="header">
  <a href="/" class="nav-btn">← 仪表盘</a>
  <h1>知识库</h1>
  <div style="display:flex;gap:8px">
    <a href="/strategy" class="nav-btn">策略板</a>
    <a href="/review" class="nav-btn">复盘板</a>
    <a href="/trades" class="nav-btn">成交</a>
  </div>
</div>
<div class="container">
  <div class="stats">
    <div class="stat"><div class="label">规则总数</div><div class="value" id="kb-total">--</div></div>
    <div class="stat"><div class="label">分类数</div><div class="value" id="kb-cats">--</div></div>
  </div>
  <div id="kb-content" style="text-align:center;color:#8b949e;padding:20px">加载中...</div>
</div>
<script>
async function kbLoad() {
  var res = await fetch('/api/kb/rules?page=1&size=999');
  var data = await res.json();
  if (data.error) return;
  var groups = data.groups || [];
  document.getElementById('kb-total').textContent = data.total;
  document.getElementById('kb-cats').textContent = groups.length;

  var html = '';
  groups.forEach(function(g) {
    html += '<div class="cat-section">'
      + '<div class="cat-header" >'
        + '<span class="cat-title">' + g.category + '</span>'
        + '<span class="cat-count">' + g.rules.length + ' 条</span>'
      + '</div>'
      + '<div class="cat-body">';
    g.rules.forEach(function(r, i) {
      var confPercent = Math.round(r.confidence * 100);
      html += '<div class="rule-row">'
        + '<span class="rule-num">' + (i + 1) + '</span>'
        + '<span class="rule-text">' + r.rule + '</span>'
        + '<span class="rule-conf">' + confPercent + '%</span>'
        + '</div>';
    });
    html += '</div></div>';
  });
  var container = document.getElementById('kb-content');
  container.innerHTML = html || '<div style="text-align:center;color:#8b949e;padding:20px">暂无规则</div>';
  container.addEventListener('click', function(e) {
    var header = e.target.closest('.cat-header');
    if (header) {
      header.nextElementSibling.classList.toggle('collapsed');
    }
  });
}
kbLoad();
</script>
</body>
</html>"""

TRADES_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>成交明细 · BroCode</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { background: #0d1117; color: #c9d1d9; font: 13px 'SF Mono', 'Cascadia Code', Consolas, monospace; padding: 20px; }
  a { color: #58a6ff; text-decoration: none; }
  .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; max-width: 1400px; margin-left: auto; margin-right: auto; }
  .header h1 { font-size: 18px; color: #e6edf3; }
  .nav-btn { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 16px; border-radius: 6px; cursor: pointer; font-family: inherit; font-size: 12px; text-decoration: none; display: inline-block; transition: background 0.2s, border-color 0.2s; }
  .nav-btn:hover { background: #30363d; border-color: #58a6ff; color: #58a6ff; }
  .container { max-width: 1400px; margin: 0 auto; }
  .stats { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 12px 20px; margin-bottom: 16px; display: flex; gap: 32px; font-size: 12px; }
  .stats .stat .label { color: #8b949e; }
  .stats .stat .value { color: #e6edf3; font-weight: bold; font-size: 15px; }
  table { width: 100%; border-collapse: collapse; background: #161b22; border: 1px solid #30363d; border-radius: 8px; overflow: hidden; }
  th { color: #8b949e; font-weight: normal; font-size: 10px; text-transform: uppercase; letter-spacing: 1px; padding: 10px 12px; border-bottom: 1px solid #30363d; text-align: left; white-space: nowrap; }
  th.right { text-align: right; }
  td { padding: 8px 12px; border-bottom: 1px solid #21262d; font-size: 12px; }
  tr:hover { background: #1c2128; }
  .side-buy { color: #3fb950; font-weight: bold; }
  .side-sell { color: #f85149; font-weight: bold; }
  .pagination { display: flex; justify-content: center; align-items: center; gap: 16px; margin-top: 20px; font-size: 13px; }
  .pagination button { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 20px; border-radius: 4px; cursor: pointer; font-family: inherit; font-size: 12px; }
  .pagination button:hover { background: #30363d; }
  .pagination button:disabled { opacity: 0.4; cursor: default; }
  .pagination .info { color: #8b949e; }
</style>
</head>
<body>
<div class="header">
  <a href="/" class="nav-btn">← 仪表盘</a>
  <h1>成交明细</h1>
  <div style="display:flex;gap:8px">
    <a href="/strategy" class="nav-btn">策略板</a>
    <a href="/review" class="nav-btn">复盘板</a>
    <a href="/kb" class="nav-btn">知识库</a>
  </div>
</div>
<div class="container">
  <div class="stats">
    <div class="stat"><div class="label">成交总数</div><div class="value" id="tr-total">--</div></div>
  </div>
  <table>
    <thead>
      <tr><th style="width:40px">#</th><th>时间</th><th>交易对</th><th style="width:50px">方向</th><th class="right">数量</th><th class="right">价格</th></tr>
    </thead>
    <tbody id="tr-tbody"><tr><td colspan="6" class="empty" style="text-align:center;color:#8b949e;padding:20px">加载中...</td></tr></tbody>
  </table>
  <div class="pagination">
    <button id="btn-prev" onclick="trLoadPage(trPage-1)" disabled>上一页</button>
    <span class="info" id="tr-page-info">--</span>
    <button id="btn-next" onclick="trLoadPage(trPage+1)" disabled>下一页</button>
  </div>
</div>
<script>
var trPage = 1, trPages = 1;
async function trLoad() {
  var res = await fetch('/api/trades/list?page=' + trPage + '&size=20');
  var data = await res.json();
  if (data.error) return;
  trPages = data.total_pages;
  document.getElementById('tr-total').textContent = data.total;
  document.getElementById('tr-page-info').textContent = '第' + data.page + '页 / 共' + data.total_pages + '页';
  document.getElementById('btn-prev').disabled = data.page <= 1;
  document.getElementById('btn-next').disabled = data.page >= data.total_pages;
  var items = data.items || [];
  document.getElementById('tr-tbody').innerHTML = items.length
    ? items.map(function(t, i) {
        var ts = t.timestamp ? new Date(t.timestamp * 1000).toLocaleString('zh-CN') : '--';
        return '<tr>'
          + '<td style="color:#8b949e;text-align:center">' + ((data.page-1)*20 + i + 1) + '</td>'
          + '<td style="color:#8b949e;font-size:11px">' + ts + '</td>'
          + '<td style="color:#e6edf3;font-weight:bold">' + (t.symbol||'') + '</td>'
          + '<td class="' + (t.side==='buy'?'side-buy':'side-sell') + '">' + (t.side||'').toUpperCase() + '</td>'
          + '<td style="text-align:right">' + (t.amount||0) + '</td>'
          + '<td style="text-align:right;color:#c9d1d9">$' + (t.price||0).toFixed(4) + '</td>'
          + '</tr>';
      }).join('')
    : '<tr><td colspan="6" style="text-align:center;color:#8b949e;padding:20px">暂无成交</td></tr>';
}
function trLoadPage(p) { if (p < 1 || p > trPages) return; trPage = p; trLoad(); }
trLoad();
</script>
</body>
</html>"""

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>BroCode Dashboard</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body {
    font-family: 'SF Mono', 'Consolas', 'Monaco', monospace;
    background: #0d1117; color: #c9d1d9; padding: 20px;
  }
  .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; max-width: 1400px; margin: 0 auto; }
  .card {
    background: #161b22; border: 1px solid #30363d;
    border-radius: 8px; padding: 16px; min-height: 200px;
  }
  .card h3 {
    color: #58a6ff; margin-bottom: 12px; font-size: 13px;
    text-transform: uppercase; letter-spacing: 1px;
  }
  .row {
    display: flex; justify-content: space-between; padding: 6px 0;
    font-size: 12px; border-bottom: 1px solid #21262d;
  }
  .long { color: #3fb950; } .short { color: #f85149; }
  .badge {
    padding: 1px 6px; border-radius: 3px; font-size: 10px;
    margin-left: 4px;
  }
  .badge-confidence { background: #1f6feb33; color: #58a6ff; }
  .badge-internal { background: #d2992222; color: #d29922; }
  .badge-external { background: #3fb95022; color: #3fb950; }
  #status {
    padding: 8px 16px; border-radius: 4px; margin-bottom: 16px;
    font-size: 12px; max-width: 1400px; margin-left: auto; margin-right: auto;
  }
  .live { background: #3fb95022; color: #3fb950; border: 1px solid #3fb95044; }
  .paper { background: #d2992222; color: #d29922; border: 1px solid #d2992244; }
  .empty { color: #484f58; font-size: 12px; padding: 20px 0; text-align: center; }
  #pos-count, #sig-count, #trade-count, #rule-count {
    color: #58a6ff; font-weight: bold;
  }
  /* --- 资产卡片 --- */
  .portfolio-card {
    background: #161b22; border: 1px solid #30363d;
    border-radius: 8px; padding: 16px; margin-bottom: 16px;
    max-width: 1400px; margin-left: auto; margin-right: auto;
  }
  .portfolio-stats {
    display: flex; gap: 32px; margin-bottom: 12px; flex-wrap: wrap;
  }
  .portfolio-stat { font-size: 12px; }
  .portfolio-stat .label { color: #8b949e; margin-bottom: 2px; }
  .portfolio-stat .value { font-size: 18px; font-weight: bold; color: #c9d1d9; }
  .portfolio-stat .value.positive { color: #3fb950; }
  .portfolio-stat .value.negative { color: #f85149; }
  #top-unrealized.positive { color: #3fb950; }
  #top-unrealized.negative { color: #f85149; }
  .chart-container { position: relative; width: 100%; height: 240px; margin-bottom: 8px; }
  .chart-container canvas { width: 100%; height: 100%; display: block; }
  .range-buttons { display: flex; gap: 4px; }
  .range-btn {
    background: #21262d; border: 1px solid #30363d; color: #8b949e;
    padding: 4px 12px; border-radius: 4px; cursor: pointer; font-size: 11px;
    font-family: inherit;
  }
  .range-btn.active {
    background: #1f6feb33; color: #58a6ff; border-color: #1f6feb;
  }
  /* --- 持仓卡片 --- */
  .position-card {
    border: 1px solid #30363d; border-radius: 6px; padding: 10px 12px;
    margin-bottom: 8px; font-size: 12px;
  }
  .position-card .pos-header {
    display: flex; justify-content: space-between; align-items: center;
    margin-bottom: 6px;
  }
  .position-card .pos-symbol { font-weight: bold; color: #e6edf3; font-size: 13px; }
  .position-card .pos-pnl { font-size: 14px; font-weight: bold; }
  .position-card .pos-detail {
    display: grid; grid-template-columns: 1fr 1fr; gap: 3px 16px;
    color: #8b949e; font-size: 11px;
  }
  .position-card .pos-detail span { color: #c9d1d9; }
  .position-card .pos-reason {
    margin-top: 6px; padding-top: 6px; border-top: 1px solid #21262d;
    color: #8b949e; font-size: 11px;
  }
  .position-card .pos-reason span { color: #c9d1d9; }
  .history-section { margin-top: 12px; border-top: 1px solid #30363d; padding-top: 10px; }
  /* --- 市场热度 --- */
  .heat-card {
    background: #161b22; border: 1px solid #30363d;
    border-radius: 8px; padding: 16px; margin-bottom: 16px;
    max-width: 1400px; margin-left: auto; margin-right: auto;
  }
  .heat-card h3 { color: #58a6ff; margin-bottom: 4px; font-size: 13px; text-transform: uppercase; letter-spacing: 1px; }
  .heat-subtitle { color: #8b949e; font-size: 10px; margin-bottom: 12px; }
  .heat-table { width: 100%; border-collapse: collapse; font-size: 12px; }
  .heat-table th {
    color: #8b949e; font-weight: normal; font-size: 10px;
    text-transform: uppercase; letter-spacing: 1px;
    padding: 6px 8px; border-bottom: 1px solid #30363d; text-align: left;
  }
  .heat-table th.right { text-align: right; }
  .heat-table td { padding: 5px 8px; border-bottom: 1px solid #21262d; }
  .heat-table tr:hover { background: #1c2128; }
  .heat-rank { color: #8b949e; width: 28px; text-align: center; }
  .heat-rank.top1 { color: #f0c040; }
  .heat-rank.top2 { color: #a0a0a0; }
  .heat-rank.top3 { color: #c08040; }
  .heat-symbol { font-weight: bold; color: #e6edf3; }
  .heat-mentions { color: #c9d1d9; text-align: right; }
  .heat-score { text-align: right; font-weight: bold; }
  .heat-score.bullish { color: #3fb950; }
  .heat-score.bearish { color: #f85149; }
  .heat-sentiment-bar {
    width: 100%; height: 4px; background: #21262d; border-radius: 2px;
    margin-top: 2px;
  }
  .heat-sentiment-fill { height: 100%; border-radius: 2px; transition: width 0.5s; }
  .heat-sentiment-fill.bullish { background: #3fb950; }
  .heat-sentiment-fill.bearish { background: #f85149; }
  .heat-updated { color: #8b949e; font-size: 10px; margin-top: 10px; text-align: right; }
  .pagination-bar { display: flex; justify-content: center; align-items: center; gap: 8px; margin-top: 10px; padding-top: 8px; border-top: 1px solid #21262d; }
  .pg-btn { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 2px 10px; border-radius: 3px; cursor: pointer; font-family: inherit; font-size: 11px; }
  .pg-btn:hover { background: #30363d; }
  .pg-btn:disabled { opacity: 0.3; cursor: default; }
  .pg-info { color: #8b949e; font-size: 11px; }
  .nav-bar { display: flex; gap: 8px; margin-bottom: 12px; max-width: 1400px; margin-left: auto; margin-right: auto; }
  .nav-btn { background: #21262d; border: 1px solid #30363d; color: #c9d1d9; padding: 6px 16px; border-radius: 6px; cursor: pointer; font-family: inherit; font-size: 12px; text-decoration: none; display: inline-block; transition: background 0.2s, border-color 0.2s; }
  .nav-btn:hover { background: #30363d; border-color: #58a6ff; color: #58a6ff; }
  .nav-btn.active { background: #1f6feb33; border-color: #1f6feb; color: #58a6ff; }
  .nav-desc { color: #484f58; font-size: 10px; }
  .gainers-row {
    display: grid; grid-template-columns: 1fr 1fr; gap: 16px;
    max-width: 1400px; margin: 0 auto 16px auto;
  }
  .gainers-card {
    background: #161b22; border: 1px solid #30363d;
    border-radius: 8px; padding: 16px;
  }
  .gainers-card h3 { color: #3fb950; margin-bottom: 8px; font-size: 13px; text-transform: uppercase; letter-spacing: 1px; }
  .gainers-table { width: 100%; border-collapse: collapse; font-size: 12px; }
  .gainers-table th {
    color: #8b949e; font-weight: normal; font-size: 10px;
    text-transform: uppercase; letter-spacing: 1px;
    padding: 5px 8px; border-bottom: 1px solid #30363d; text-align: left;
  }
  .gainers-table th.right { text-align: right; }
  .gainers-table td { padding: 4px 8px; border-bottom: 1px solid #21262d; }
  .gainers-table tr:hover { background: #1c2128; }
  .gainer-rank { color: #8b949e; width: 24px; text-align: center; font-size: 11px; }
  .gainer-rank.hot { color: #f85149; font-weight: bold; }
  .gainer-symbol { font-weight: bold; color: #e6edf3; }
  .gainer-change { text-align: right; font-weight: bold; }
  .gainer-change.up { color: #3fb950; }
  .gainer-change.down { color: #f85149; }
  .gainer-price { text-align: right; color: #c9d1d9; }

</style>
</head>
<body>
<div id="status" class="paper">
  BroCode Dashboard
  | <span id="mode">paper</span>
  | 持仓: <span id="pos-count">0</span>
  | 信号: <span id="sig-count">0</span>
  | 成交: <span id="trade-count">0</span>
  | 知识库: <span id="rule-count">0</span>
  | 未实现盈亏: <span id="top-unrealized">--</span>
</div>

<div class="nav-bar">
  <a href="/" class="nav-btn active">仪表盘</a>
  <a href="/strategy" class="nav-btn">策略板<div class="nav-desc">交易规则</div></a>
  <a href="/review" class="nav-btn">复盘板<div class="nav-desc">交易分析</div></a>
  <a href="/kb" class="nav-btn">知识库<div class="nav-desc">规则沉淀</div></a>
  <a href="/trades" class="nav-btn">成交<div class="nav-desc">历史明细</div></a>
</div>

<div class="portfolio-card">
  <h3>资产概览</h3>
  <div class="portfolio-stats">
    <div class="portfolio-stat">
      <div class="label">总资产</div>
      <div class="value" id="pf-equity">--</div>
    </div>
    <div class="portfolio-stat">
      <div class="label">持仓价值</div>
      <div class="value" id="pf-pos-value">--</div>
    </div>
    <div class="portfolio-stat">
      <div class="label">今日盈亏</div>
      <div class="value" id="pf-daily-pnl">--</div>
    </div>
    <div class="portfolio-stat">
      <div class="label">未实现盈亏</div>
      <div class="value" id="pf-unrealized">--</div>
    </div>
  </div>
  <div class="chart-container">
    <canvas id="equity-chart"></canvas>
  </div>
  <div class="range-buttons">
    <button class="range-btn active" data-range="1d">1D</button>
    <button class="range-btn" data-range="7d">7D</button>
    <button class="range-btn" data-range="30d">30D</button>
    <button class="range-btn" data-range="1y">1Y</button>
  </div>
</div>

<div class="gainers-row">
  <div class="gainers-card">
    <h3>涨幅榜 · 全市场 Top 10 <span id="gainers-updated" style="color:#8b949e;font-weight:normal;font-size:10px"></span></h3>
    <table class="gainers-table">
      <thead>
        <tr><th></th><th>币种</th><th class="right">价格</th><th class="right">24H涨跌</th></tr>
      </thead>
      <tbody id="gainers-tbody">
        <tr><td colspan="4" class="empty">加载中...</td></tr>
      </tbody>
    </table>
  </div>
  <div class="gainers-card">
    <h3>主流币合约 · Top 10 <span id="mainstream-updated" style="color:#8b949e;font-weight:normal;font-size:10px"></span></h3>
    <table class="gainers-table">
      <thead>
        <tr><th></th><th>币种</th><th class="right">价格</th><th class="right">24H涨跌</th></tr>
      </thead>
      <tbody id="mainstream-tbody">
        <tr><td colspan="4" class="empty">加载中...</td></tr>
      </tbody>
    </table>
  </div>
</div>

<div class="heat-card">
  <h3>市场热度 · 币安广场</h3>
  <div class="heat-subtitle" id="heat-updated-text">等待数据...</div>
  <table class="heat-table">
    <thead>
      <tr><th></th><th>币种</th><th class="right">综合</th><th>情绪</th><th>涨跌</th><th>量比</th><th>费率</th><th class="right">24H</th></tr>
    </thead>
    <tbody id="heat-tbody">
      <tr><td colspan="8" class="empty">加载中...</td></tr>
    </tbody>
  </table>
  <div class="heat-updated" id="heat-updated-time"></div>
</div>

<div class="grid">
  <div class="card">
    <h3>持仓</h3>
    <div id="positions"><div class="empty">暂无持仓</div></div>
    <div id="pos-pagination" class="pagination-bar" style="display:none"></div>
    <div class="history-section">
      <a href="/history" style="color:#58a6ff;font-size:12px;text-decoration:none">查看历史持仓 →</a>
    </div>
  </div>
  <div class="card">
    <h3>最近信号</h3>
    <div id="signals"><div class="empty">暂无信号</div></div>
    <div id="sig-pagination" class="pagination-bar" style="display:none"></div>
  </div>
</div>

<script>
var pageSize = 10;
var pages = { pos: 1, sig: 1 };

function goPage(section, page) {
  if (page < 1) return;
  pages[section] = page;
  fetchState();
}

function renderPagination(id, data, section) {
  var bar = document.getElementById(id);
  if (!data || data.total_pages <= 1) {
    bar.style.display = 'none';
    return;
  }
  bar.style.display = 'flex';
  bar.innerHTML = '';

  var prevBtn = document.createElement('button');
  prevBtn.className = 'pg-btn';
  prevBtn.textContent = '←';
  if (data.page <= 1) { prevBtn.disabled = true; }
  else { prevBtn.onclick = function() { goPage(section, data.page - 1); }; }

  var info = document.createElement('span');
  info.className = 'pg-info';
  info.textContent = data.page + ' / ' + data.total_pages + '页（共' + data.total + '条）';

  var nextBtn = document.createElement('button');
  nextBtn.className = 'pg-btn';
  nextBtn.textContent = '→';
  if (data.page >= data.total_pages) { nextBtn.disabled = true; }
  else { nextBtn.onclick = function() { goPage(section, data.page + 1); }; }

  bar.appendChild(prevBtn);
  bar.appendChild(info);
  bar.appendChild(nextBtn);
}

// SSE 事件流 — 感知数据变化
const evtSource = new EventSource("/api/stream");
evtSource.onmessage = (event) => {
  const data = JSON.parse(event.data);
  document.getElementById("pos-count").textContent = data.positions;
  document.getElementById("sig-count").textContent = data.signals;
  document.getElementById("trade-count").textContent = data.trades;
  document.getElementById("rule-count").textContent = data.kb_rules;
  fetchState();
};

async function fetchState() {
  try {
    var params = 'pos_page=' + pages.pos + '&sig_page=' + pages.sig + '&size=' + pageSize;
    var res = await fetch('/api/state?' + params);
    var s = await res.json();
    if (s.error) return;

    // 持仓渲染
    var posData = s.positions;
    var posItems = posData.items || [];
    document.getElementById("positions").innerHTML = posItems.length
      ? posItems.map(function(p) {
          var pnlClass = p.unrealized_pnl >= 0 ? 'positive' : 'negative';
          var pnlSign = p.unrealized_pnl >= 0 ? '+' : '';
          var roiSign = p.roi_pct >= 0 ? '+' : '';
          var sideClass = p.side === 'long' ? 'long' : 'short';
          var openedAt = p.opened_at ? new Date(p.opened_at * 1000).toLocaleString('zh-CN') : '--';
          return '<div class="position-card">'
            + '<div class="pos-header">'
            + '<span class="pos-symbol">' + p.symbol + ' <span class="' + sideClass + '">' + p.side.toUpperCase() + '</span></span>'
            + '<span class="pos-pnl ' + pnlClass + '">' + pnlSign + '$' + Math.abs(p.unrealized_pnl).toLocaleString() + ' (' + roiSign + p.roi_pct.toFixed(2) + '%)</span>'
            + '</div>'
            + '<div class="pos-detail">'
            + '<div>开仓价 <span>$' + p.entry_price.toLocaleString() + '</span></div>'
            + '<div>当前价 <span>$' + (p.current_price || 0).toLocaleString() + '</span></div>'
            + '<div>持仓量 <span>' + p.size + '</span></div>'
            + '<div>持仓成本 <span>$' + p.margin.toLocaleString() + '</span></div>'
            + '<div>杠杆 <span>' + (p.leverage || '1x') + '</span></div>'
            + '<div>强平 <span>' + (p.liquidation_price ? '$' + p.liquidation_price : '--') + '</span></div>'
            + '</div>'
            + (p.open_reason ? '<div class="pos-reason">开仓原因 <span>' + p.open_reason + '</span></div>' : '')
            + '</div>';
        }).join("")
      : '<div class="empty">暂无持仓</div>';
    renderPagination('pos-pagination', posData, 'pos');

    // 信号渲染
    var sigData = s.signals;
    var sigItems = sigData.items || [];
    document.getElementById("signals").innerHTML = sigItems.length
      ? sigItems.map(function(sig) {
          return '<div class="row">'
            + '<span>' + sig.symbol + '</span>'
            + '<span class="' + sig.direction + '">' + sig.direction.toUpperCase()
            + '<span class="badge badge-confidence">' + (sig.confidence * 100).toFixed(0) + '%</span>'
            + ' ' + sig.reason
            + '</span></div>';
        }).join("")
      : '<div class="empty">暂无信号</div>';
    renderPagination('sig-pagination', sigData, 'sig');

    // 顶部状态栏计数
    document.getElementById("pos-count").textContent = posData.total;
    document.getElementById("sig-count").textContent = sigData.total;
    document.getElementById("trade-count").textContent = s.trades ? s.trades.total : 0;
    document.getElementById("rule-count").textContent = s.kb_rules ? s.kb_rules.total : 0;

    // 顶部未实现盈亏汇总
    var totalUpnl = s.portfolio ? s.portfolio.unrealized_pnl : 0;
    if (!totalUpnl && posData.total > 0) {
      // fallback: sum from all positions (only current page, but portfolio should have it)
      totalUpnl = posItems.reduce(function(sum, p) { return sum + (p.unrealized_pnl || 0); }, 0);
    }
    var upnlTop = document.getElementById('top-unrealized');
    upnlTop.textContent = (totalUpnl >= 0 ? '+' : '') + '$' + Math.abs(totalUpnl).toLocaleString();
    upnlTop.className = totalUpnl >= 0 ? 'positive' : 'negative';
  } catch(e) {}
}

let currentRange = '1d';
let chartData = [];

document.querySelectorAll('.range-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.range-btn').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    currentRange = btn.dataset.range;
    fetchPortfolio();
  });
});

async function fetchPortfolio() {
  try {
    const res = await fetch('/api/portfolio?range=' + currentRange);
    const data = await res.json();
    if (data.error) return;

    if (data.summary) {
      var s = data.summary;
      document.getElementById('pf-equity').textContent = '$' + s.total_equity.toLocaleString();
      document.getElementById('pf-pos-value').textContent = '$' + s.position_value.toLocaleString();

      var pnlEl = document.getElementById('pf-daily-pnl');
      var sign = s.daily_pnl >= 0 ? '+' : '';
      pnlEl.textContent = sign + '$' + Math.abs(s.daily_pnl).toLocaleString()
        + ' (' + (s.daily_pnl_pct >= 0 ? '+' : '') + s.daily_pnl_pct.toFixed(2) + '%)';
      pnlEl.className = 'value ' + (s.daily_pnl >= 0 ? 'positive' : 'negative');

      var upnlEl = document.getElementById('pf-unrealized');
      upnlEl.textContent = (s.unrealized_pnl >= 0 ? '+' : '') + '$' + Math.abs(s.unrealized_pnl).toLocaleString();
      upnlEl.className = 'value ' + (s.unrealized_pnl >= 0 ? 'positive' : 'negative');
    }

    chartData = data.snapshots || [];
    drawChart();
  } catch(e) {}
}

function drawChart() {
  var canvas = document.getElementById('equity-chart');
  var container = canvas.parentElement;
  var W = container.clientWidth;
  var H = 240;
  var dpr = window.devicePixelRatio || 1;

  canvas.width = W * dpr;
  canvas.height = H * dpr;
  canvas.style.width = W + 'px';
  canvas.style.height = H + 'px';

  var ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, W, H);

  if (chartData.length < 2) {
    ctx.fillStyle = '#484f58';
    ctx.font = '12px monospace';
    ctx.textAlign = 'center';
    ctx.fillText('数据不足（等待快照...）', W / 2, H / 2);
    return;
  }

  var min = Infinity, max = -Infinity;
  for (var i = 0; i < chartData.length; i++) {
    if (chartData[i].equity < min) min = chartData[i].equity;
    if (chartData[i].equity > max) max = chartData[i].equity;
  }
  var range = max - min || 100;
  min -= range * 0.15;
  max += range * 0.15;
  if (min < 0) min = 0;

  var m = { top: 10, right: 20, bottom: 24, left: 70 };
  var pw = W - m.left - m.right;
  var ph = H - m.top - m.bottom;

  // Y-axis
  ctx.strokeStyle = '#21262d';
  ctx.lineWidth = 1;
  ctx.fillStyle = '#8b949e';
  ctx.font = '10px monospace';
  ctx.textAlign = 'right';
  var grids = 5;
  for (var i = 0; i <= grids; i++) {
    var y = m.top + (ph * i / grids);
    var val = max - ((max - min) * i / grids);
    ctx.fillText('$' + val.toFixed(0), m.left - 6, y + 4);
    if (i > 0 && i < grids) {
      ctx.beginPath();
      ctx.moveTo(m.left, y);
      ctx.lineTo(W - m.right, y);
      ctx.stroke();
    }
  }

  // X-axis
  ctx.textAlign = 'center';
  var xIndices = [0, Math.floor(chartData.length / 3), Math.floor(2 * chartData.length / 3), chartData.length - 1];
  for (var j = 0; j < xIndices.length; j++) {
    var idx = xIndices[j];
    var x = m.left + (idx / (chartData.length - 1)) * pw;
    var d = new Date(chartData[idx].ts * 1000);
    var label = currentRange === '1d'
      ? String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0')
      : (d.getMonth() + 1) + '/' + d.getDate();
    ctx.fillText(label, x, H - 4);
  }

  // Line
  var toX = function(i) { return m.left + (i / (chartData.length - 1)) * pw; };
  var toY = function(v) { return m.top + ph - ((v - min) / (max - min)) * ph; };

  var isUp = chartData[chartData.length - 1].equity >= chartData[0].equity;
  ctx.beginPath();
  ctx.strokeStyle = isUp ? '#3fb950' : '#f85149';
  ctx.lineWidth = 1.5;
  for (var k = 0; k < chartData.length; k++) {
    var px = toX(k), py = toY(chartData[k].equity);
    if (k === 0) ctx.moveTo(px, py);
    else ctx.lineTo(px, py);
  }
  ctx.stroke();

  // Gradient fill
  var grad = ctx.createLinearGradient(0, m.top, 0, H - m.bottom);
  var c = isUp ? '63,185,80' : '248,81,73';
  grad.addColorStop(0, 'rgba(' + c + ',0.15)');
  grad.addColorStop(1, 'rgba(' + c + ',0.0)');
  ctx.lineTo(toX(chartData.length - 1), H - m.bottom);
  ctx.lineTo(toX(0), H - m.bottom);
  ctx.closePath();
  ctx.fillStyle = grad;
  ctx.fill();
}

async function fetchHeat() {
  try {
    var res = await fetch('/api/square/heat');
    var data = await res.json();
    if (data.error) return;

    var tbody = document.getElementById('heat-tbody');
    var ranking = data.ranking || [];

    if (ranking.length === 0) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty">等待数据...</td></tr>';
      return;
    }

    var colors = ['#a371f7','#3fb950','#58a6ff','#d29922']; // 情绪/涨跌/量比/费率
    var barMax = 0.3;
    ranking.forEach(function(item) { var d = [item.sentiment,item.price_score,item.vol_surge,item.funding_signal]; for (var k=0;k<4;k++) { if (d[k]>barMax) barMax=d[k]; } });

    tbody.innerHTML = ranking.map(function(item, i) {
      var rank = i + 1;
      var rankClass = rank === 1 ? 'top1' : rank === 2 ? 'top2' : rank === 3 ? 'top3' : '';
      var changeClass = item.change_pct >= 0 ? 'bullish' : 'bearish';
      var changeSign = item.change_pct >= 0 ? '+' : '';
      var dims = [item.sentiment, item.price_score, item.vol_surge, item.funding_signal];
      var barsHtml = dims.map(function(d, j) {
        var w = Math.round(d / barMax * 100);
        return '<td style="padding:4px 3px;vertical-align:middle">'
          + '<div style="height:4px;background:#21262d;border-radius:2px;min-width:30px">'
            + '<div style="height:100%;width:' + w + '%;background:' + colors[j] + ';border-radius:2px"></div>'
          + '</div>'
        + '</td>';
      }).join('');
      return '<tr>'
        + '<td class="heat-rank ' + rankClass + '">#' + rank + '</td>'
        + '<td class="heat-symbol">' + item.symbol + '</td>'
        + '<td class="heat-score bullish" style="text-align:right">' + item.total.toFixed(2) + '</td>'
        + barsHtml
        + '<td class="heat-score ' + changeClass + '" style="text-align:right">' + changeSign + item.change_pct.toFixed(1) + '%</td>'
        + '</tr>';
    }).join('');

    if (data.updated) {
      var d = new Date(data.updated * 1000);
      var timeStr = d.getHours().toString().padStart(2, '0') + ':'
        + d.getMinutes().toString().padStart(2, '0') + ':'
        + d.getSeconds().toString().padStart(2, '0');
      document.getElementById('heat-updated-text').textContent = '更新于 ' + timeStr + ' | 四维复合评分';
      document.getElementById('heat-updated-time').textContent = '情绪(紫) 涨跌(绿) 量比(蓝) 费率(橙) · 每30秒刷新';
    }
  } catch(e) {}
}

window.addEventListener('resize', drawChart);

async function fetchGainers() {
  try {
    var res = await fetch('/api/top-gainers');
    var data = await res.json();
    if (data.error) return;
    var gainers = data.gainers || [];
    var tbody = document.getElementById('gainers-tbody');
    if (!gainers.length) { tbody.innerHTML = '<tr><td colspan="4" class="empty">暂无数据</td></tr>'; return; }
    tbody.innerHTML = gainers.map(function(g, i) {
      var rankClass = i < 3 ? ' hot' : '';
      var changeClass = g.change_pct >= 0 ? 'up' : 'down';
      var changeSign = g.change_pct >= 0 ? '+' : '';
      var price = g.price >= 1 ? g.price.toFixed(3) : g.price.toPrecision(4);
      return '<tr>'
        + '<td class="gainer-rank' + rankClass + '">' + (i+1) + '</td>'
        + '<td class="gainer-symbol">' + g.symbol + '</td>'
        + '<td class="gainer-price">$' + price + '</td>'
        + '<td class="gainer-change ' + changeClass + '">' + changeSign + g.change_pct.toFixed(2) + '%</td>'
        + '</tr>';
    }).join('');
    var ts = data.updated;
    if (ts) {
      var ago = Math.round((Date.now()/1000 - ts));
      document.getElementById('gainers-updated').textContent = '更新于 ' + ago + '秒前';
    }
  } catch(e) {}
}

async function fetchMainstream() {
  try {
    var res = await fetch('/api/top-mainstream');
    var data = await res.json();
    if (data.error) return;
    var gainers = data.gainers || [];
    var tbody = document.getElementById('mainstream-tbody');
    if (!gainers.length) { tbody.innerHTML = '<tr><td colspan="4" class="empty">暂无数据</td></tr>'; return; }
    tbody.innerHTML = gainers.map(function(g, i) {
      var rankClass = i < 3 ? ' hot' : '';
      var changeClass = g.change_pct >= 0 ? 'up' : 'down';
      var changeSign = g.change_pct >= 0 ? '+' : '';
      var price = g.price >= 1 ? g.price.toFixed(3) : g.price.toPrecision(4);
      return '<tr>'
        + '<td class="gainer-rank' + rankClass + '">' + (i+1) + '</td>'
        + '<td class="gainer-symbol">' + g.symbol + '</td>'
        + '<td class="gainer-price">$' + price + '</td>'
        + '<td class="gainer-change ' + changeClass + '">' + changeSign + g.change_pct.toFixed(2) + '%</td>'
        + '</tr>';
    }).join('');
    var ts = data.updated;
    if (ts) {
      var ago = Math.round((Date.now()/1000 - ts));
      document.getElementById('mainstream-updated').textContent = '更新于 ' + ago + '秒前';
    }
  } catch(e) {}
}

// 首次加载 + 定时轮询
fetchState();
fetchPortfolio();
fetchHeat();
fetchGainers();
fetchMainstream();
setInterval(function() { fetchState(); fetchPortfolio(); }, 3000);
setInterval(fetchHeat, 15000);
setInterval(fetchGainers, 30000);
setInterval(fetchMainstream, 30000);
</script>
</body>
</html>"""
