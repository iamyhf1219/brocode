"""
Dashboard — FastAPI Web 面板。

路由：
- GET  /            → 单页 HTML 仪表盘
- GET  /api/state   → 完整状态 JSON（持仓/信号/成交/知识库）
- GET  /api/stream  → SSE 实时推送（仅推送变化摘要，2s 间隔）
"""

import asyncio
import json
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from shared.app_state import AppState

app = FastAPI(title="BroCode Dashboard")
_app_state: AppState = None


def set_app_state(state: AppState):
    global _app_state
    _app_state = state


@app.get("/", response_class=HTMLResponse)
async def index():
    """主面板页面"""
    return HTMLResponse(DASHBOARD_HTML)


@app.get("/api/state")
async def get_state():
    """完整状态快照 API"""
    if _app_state is None:
        return {"error": "系统未就绪"}

    async with _app_state.lock:
        return {
            "positions": {
                sym: {
                    "side": p.side,
                    "size": round(p.size, 6),
                    "entry_price": round(p.entry_price, 2),
                    "stop_loss": round(p.stop_loss, 2) if p.stop_loss else None,
                }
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
        }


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
<div class="grid">
  <div class="card">
    <h3>持仓</h3>
    <div id="positions"><div class="empty">暂无持仓</div></div>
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
      ? posEntries.map(([sym, p]) =>
          `<div class="row">
            <span>${sym}</span>
            <span class="${p.side}">${p.side.toUpperCase()} ${p.size} @ $${p.entry_price}
              ${p.stop_loss ? ' SL:' + p.stop_loss : ''}
            </span>
          </div>`).join("")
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

// 首次加载 + 定时轮询
fetchState();
setInterval(fetchState, 3000);
</script>
</body>
</html>"""
