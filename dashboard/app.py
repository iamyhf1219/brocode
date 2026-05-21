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
from fastapi import FastAPI, Request, Query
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
        "entry_price": round(p.entry_price, 2),
        "stop_loss": round(p.stop_loss, 2) if p.stop_loss else None,
        "opened_at": p.opened_at,
        "open_reason": p.open_reason,
        "current_price": round(current_price, 2),
        "unrealized_pnl": round(unrealized_pnl, 2),
        "roi_pct": round(roi_pct, 2),
        "margin": round(p.size * p.entry_price, 2),
        "leverage": "1x",
        "liquidation_price": None,
    }


@app.get("/api/state")
async def get_state():
    """完整状态快照 API"""
    if _app_state is None:
        return {"error": "系统未就绪"}

    async with _app_state.lock:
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
            "positions": {
                sym: _enrich_position(sym, p)
                for sym, p in _app_state.positions.items()
            },
            "signals": [
                {
                    "symbol": s.symbol,
                    "direction": s.direction,
                    "confidence": round(s.confidence, 2),
                    "strategy": s.strategy,
                    "reason": s.reason,
                }
                for s in _app_state.signals[-10:]
            ],
            "trades": _app_state.trades[-20:],
            "kb_rules": _app_state.kb_rules[-20:],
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
async def get_positions_history():
    """已平仓历史"""
    if _app_state is None:
        return {"error": "system not ready"}
    async with _app_state.lock:
        closed = list(_app_state.closed_positions)
    return {
        "closed": [
            {
                "symbol": c.symbol,
                "side": c.side,
                "size": round(c.size, 6),
                "entry_price": round(c.entry_price, 2),
                "exit_price": round(c.exit_price, 2),
                "pnl": round(c.pnl, 2),
                "pnl_pct": round(c.pnl_pct, 2),
                "opened_at": c.opened_at,
                "closed_at": c.closed_at,
                "open_reason": c.open_reason,
                "strategy": c.strategy,
            }
            for c in reversed(closed)
        ]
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
    """实时市场热度排名（币安广场）"""
    if _app_state is None:
        return {"error": "系统未就绪"}

    async with _app_state.lock:
        items = list(_app_state.square_sentiments.items())

    if not items:
        return {"ranking": [], "updated": 0}

    ranked = sorted(items, key=lambda x: x[1].get("mentions", 0), reverse=True)
    return {
        "updated": max((v.get("timestamp", 0) for _, v in ranked), default=0),
        "ranking": [
            {
                "symbol": sym,
                "mentions": data["mentions"],
                "score": round(data["score"], 3),
                "bullish": round(data["bullish"], 2),
                "bearish": round(data["bearish"], 2),
            }
            for sym, data in ranked
        ],
    }


# ============================================================
# 单页 HTML 仪表盘
# ============================================================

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
  /* --- 历史持仓 --- */
  .history-section { margin-top: 12px; border-top: 1px solid #30363d; padding-top: 10px; }
  .history-toggle {
    background: #21262d; border: 1px solid #30363d; color: #8b949e;
    padding: 4px 12px; border-radius: 4px; cursor: pointer; font-size: 11px;
    font-family: inherit; margin-bottom: 8px;
  }
  .history-toggle.active { color: #58a6ff; border-color: #1f6feb; }
  .history-item {
    border-bottom: 1px solid #21262d; padding: 6px 0; font-size: 11px;
  }
  .history-item .hi-top { display: flex; justify-content: space-between; margin-bottom: 2px; }
  .history-item .hi-detail { color: #8b949e; font-size: 10px; }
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
</div>

<div class="portfolio-card">
  <h3>资产概览</h3>
  <div class="portfolio-stats">
    <div class="portfolio-stat">
      <div class="label">总资产</div>
      <div class="value" id="pf-equity">--</div>
    </div>
    <div class="portfolio-stat">
      <div class="label">可用 USDT</div>
      <div class="value" id="pf-available">--</div>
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

<div class="heat-card">
  <h3>市场热度 · 币安广场</h3>
  <div class="heat-subtitle" id="heat-updated-text">等待数据...</div>
  <table class="heat-table">
    <thead>
      <tr>
        <th></th>
        <th>交易对</th>
        <th class="right">提及</th>
        <th>情绪</th>
        <th class="right">分数</th>
      </tr>
    </thead>
    <tbody id="heat-tbody">
      <tr><td colspan="5" class="empty">等待币安广场数据...</td></tr>
    </tbody>
  </table>
  <div class="heat-updated" id="heat-updated-time"></div>
</div>

<div class="grid">
  <div class="card">
    <h3>持仓</h3>
    <div id="positions"><div class="empty">暂无持仓</div></div>
    <div class="history-section">
      <button class="history-toggle" onclick="toggleHistory()">历史持仓 ▸</button>
      <div id="history-positions" style="display:none;"></div>
    </div>
  </div>
  <div class="card">
    <h3>最近信号</h3>
    <div id="signals"><div class="empty">暂无信号</div></div>
  </div>
  <div class="card">
    <h3>知识库规则</h3>
    <div id="risk"><div class="empty">暂无规则</div></div>
  </div>
  <div class="card">
    <h3>最近成交</h3>
    <div id="trades"><div class="empty">暂无成交</div></div>
  </div>
</div>

<script>
// SSE 事件流 — 感知数据变化
const evtSource = new EventSource("/api/stream");
evtSource.onmessage = (event) => {
  const data = JSON.parse(event.data);
  document.getElementById("pos-count").textContent = data.positions;
  document.getElementById("sig-count").textContent = data.signals;
  document.getElementById("trade-count").textContent = data.trades;
  document.getElementById("rule-count").textContent = data.kb_rules;
  // SSE 推送后立即拉取完整状态
  fetchState();
};

// 定时轮询完整状态（SSE fallback）
async function fetchState() {
  try {
    const res = await fetch("/api/state");
    const s = await res.json();
    if (s.error) return;

    // 持仓渲染
    const posEntries = Object.entries(s.positions || {});
    document.getElementById("positions").innerHTML = posEntries.length
      ? posEntries.map(([sym, p]) => {
          const pnlClass = p.unrealized_pnl >= 0 ? 'positive' : 'negative';
          const pnlSign = p.unrealized_pnl >= 0 ? '+' : '';
          const roiSign = p.roi_pct >= 0 ? '+' : '';
          const sideClass = p.side === 'long' ? 'long' : 'short';
          const openedAt = p.opened_at ? new Date(p.opened_at * 1000).toLocaleString('zh-CN') : '--';
          return `<div class="position-card">
            <div class="pos-header">
              <span class="pos-symbol">${sym} <span class="${sideClass}">${p.side.toUpperCase()}</span></span>
              <span class="pos-pnl ${pnlClass}">${pnlSign}$${Math.abs(p.unrealized_pnl).toLocaleString()} (${roiSign}${p.roi_pct.toFixed(2)}%)</span>
            </div>
            <div class="pos-detail">
              <div>开仓价 <span>$${p.entry_price.toLocaleString()}</span></div>
              <div>当前价 <span>$${(p.current_price || 0).toLocaleString()}</span></div>
              <div>持仓量 <span>${p.size}</span></div>
              <div>持仓成本 <span>$${p.margin.toLocaleString()}</span></div>
              <div>杠杆 <span>${p.leverage || '1x'}</span></div>
              <div>强平 <span>${p.liquidation_price ? '$' + p.liquidation_price : '--'}</span></div>
            </div>
            ${p.open_reason ? `<div class="pos-reason">开仓原因 <span>${p.open_reason}</span></div>` : ''}
          </div>`;
        }).join("")
      : '<div class="empty">暂无持仓</div>';

    // 信号渲染
    document.getElementById("signals").innerHTML = (s.signals || []).length
      ? s.signals.map(sig =>
          `<div class="row">
            <span>${sig.symbol}</span>
            <span class="${sig.direction}">${sig.direction.toUpperCase()}
              <span class="badge badge-confidence">${(sig.confidence*100).toFixed(0)}%</span>
              ${sig.reason}
            </span>
          </div>`).join("")
      : '<div class="empty">暂无信号</div>';

    // 成交渲染
    document.getElementById("trades").innerHTML = (s.trades || []).length
      ? s.trades.map(t =>
          `<div class="row">
            <span>${t.symbol || ''}</span>
            <span class="${t.side === 'buy' ? 'long' : 'short'}">
              ${t.side?.toUpperCase() || ''} ${t.amount || ''} @ $${(t.price || 0).toFixed(2)}
            </span>
          </div>`).join("")
      : '<div class="empty">暂无成交</div>';

    // 知识库渲染
    document.getElementById("risk").innerHTML = (s.kb_rules || []).length
      ? s.kb_rules.map(r =>
          `<div class="row"><span>KB</span><span>${r}</span></div>`).join("")
      : '<div class="empty">暂无规则</div>';
  } catch(e) {
    // 静默处理网络错误
  }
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
      document.getElementById('pf-available').textContent = '$' + s.available_usdt.toLocaleString();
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

var historyOpen = false;
async function toggleHistory() {
  var btn = document.querySelector('.history-toggle');
  var div = document.getElementById('history-positions');
  historyOpen = !historyOpen;
  if (historyOpen) {
    btn.textContent = '历史持仓 ▾';
    btn.classList.add('active');
    div.style.display = 'block';
    await fetchHistory();
  } else {
    btn.textContent = '历史持仓 ▸';
    btn.classList.remove('active');
    div.style.display = 'none';
  }
}

async function fetchHistory() {
  try {
    var res = await fetch('/api/positions/history');
    var data = await res.json();
    var div = document.getElementById('history-positions');
    if (!data.closed || data.closed.length === 0) {
      div.innerHTML = '<div class="empty" style="padding:10px 0">暂无历史持仓</div>';
      return;
    }
    div.innerHTML = data.closed.map(function(c) {
      var pnlClass = c.pnl >= 0 ? 'positive' : 'negative';
      var pnlSign = c.pnl >= 0 ? '+' : '';
      var sideClass = c.side === 'long' ? 'long' : 'short';
      var openedAt = c.opened_at ? new Date(c.opened_at * 1000).toLocaleString('zh-CN') : '--';
      var closedAt = c.closed_at ? new Date(c.closed_at * 1000).toLocaleString('zh-CN') : '--';
      return '<div class="history-item">'
        + '<div class="hi-top">'
        + '<span>' + c.symbol + ' <span class="' + sideClass + '">' + c.side.toUpperCase() + '</span> ' + c.size + '</span>'
        + '<span class="' + pnlClass + '">' + pnlSign + '$' + Math.abs(c.pnl).toLocaleString() + ' (' + pnlSign + c.pnl_pct.toFixed(2) + '%)</span>'
        + '</div>'
        + '<div class="hi-detail">'
        + '开仓 ' + openedAt + ' @ $' + c.entry_price.toLocaleString()
        + ' → 平仓 ' + closedAt + ' @ $' + c.exit_price.toLocaleString()
        + (c.strategy ? ' | ' + c.strategy : '')
        + (c.open_reason ? ' | ' + c.open_reason : '')
        + '</div></div>';
    }).join('');
  } catch(e) {}
}

async function fetchHeat() {
  try {
    var res = await fetch('/api/square/heat');
    var data = await res.json();
    if (data.error) return;

    var tbody = document.getElementById('heat-tbody');
    var ranking = data.ranking || [];

    if (ranking.length === 0) {
      tbody.innerHTML = '<tr><td colspan="5" class="empty">等待币安广场数据...</td></tr>';
      return;
    }

    tbody.innerHTML = ranking.map(function(item, i) {
      var rank = i + 1;
      var rankClass = rank === 1 ? 'top1' : rank === 2 ? 'top2' : rank === 3 ? 'top3' : '';
      var scoreClass = item.score >= 0 ? 'bullish' : 'bearish';
      var scoreSign = item.score >= 0 ? '+' : '';
      // Sentiment bar: maps score [-1, 1] to [0%, 100%], center at 50%
      var barPct = Math.round((item.score + 1) / 2 * 100);
      var barClass = item.score >= 0 ? 'bullish' : 'bearish';
      var sentimentLabel = item.score >= 0.3 ? '看多' : item.score <= -0.3 ? '看空' : '中性';
      return '<tr>'
        + '<td class="heat-rank ' + rankClass + '">#' + rank + '</td>'
        + '<td class="heat-symbol">' + item.symbol.replace('/USDT', '') + '</td>'
        + '<td class="heat-mentions">' + item.mentions + '</td>'
        + '<td style="min-width:80px">'
          + '<div style="display:flex;justify-content:space-between;font-size:10px;margin-bottom:1px">'
            + '<span style="color:#8b949e">' + sentimentLabel + '</span>'
            + '<span style="color:#8b949e">' + item.mentions + '次</span>'
          + '</div>'
          + '<div class="heat-sentiment-bar">'
            + '<div class="heat-sentiment-fill ' + barClass + '" style="width:' + barPct + '%"></div>'
          + '</div>'
        + '</td>'
        + '<td class="heat-score ' + scoreClass + '">' + scoreSign + item.score.toFixed(2) + '</td>'
        + '</tr>';
    }).join('');

    if (data.updated) {
      var d = new Date(data.updated * 1000);
      var timeStr = d.getHours().toString().padStart(2, '0') + ':'
        + d.getMinutes().toString().padStart(2, '0') + ':'
        + d.getSeconds().toString().padStart(2, '0');
      document.getElementById('heat-updated-text').textContent = '更新于 ' + timeStr + ' | ' + ranking.length + ' 个币种';
      document.getElementById('heat-updated-time').textContent = '数据来源: binance.com/bapi/feed  ·  每60秒刷新';
    }
  } catch(e) {}
}

window.addEventListener('resize', drawChart);

// 首次加载 + 定时轮询
fetchState();
fetchPortfolio();
fetchHeat();
setInterval(function() { fetchState(); fetchPortfolio(); }, 3000);
setInterval(fetchHeat, 15000);
</script>
</body>
</html>"""
