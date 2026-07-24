"""
Hermes Gateway — 统一 Agent 入口 + 管理面板
============================================
• /v1/chat/completions  — OpenAI 兼容 API，按 model 名路由到对应 agent
• /v1/models           — 可用模型列表
• /api/sessions        — 会话管理（CRUD）
• /ui                  — 管理面板
"""

import asyncio
import json
import os
import sqlite3
import sys
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

# ── 配置 ───────────────────────────────────────────────────────────────
DATA_DIR = Path(os.environ.get("GATEWAY_DATA_DIR", Path.home() / ".hermes" / "gateway"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / "sessions.db"

# Agent 后端注册表
AGENTS = {
    "hermes-linux": {
        "base_url": os.environ.get("AGENT_LINUX_URL", "http://114.212.122.10:8001"),
        "description": "Hermes Agent（Linux 服务器）",
    },
    "claude-linux": {
        "base_url": os.environ.get("AGENT_LINUX_URL", "http://114.212.122.10:8001"),
        "description": "Claude Code（Linux 服务器）",
    },
    "hermes-wsl": {
        "base_url": os.environ.get("AGENT_WSL_URL", "http://114.212.233.97:8001"),
        "description": "Hermes Agent（WSL 本机）",
    },
}

API_KEY = os.environ.get("GATEWAY_API_KEY", "")  # 空 = 不鉴权
MAX_SESSION_HISTORY = 50  # 每条会话保留的消息数上限


# ── 数据库 ──────────────────────────────────────────────────────────────
def get_db():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY,
            title TEXT DEFAULT '',
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            message_count INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL REFERENCES sessions(id),
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            model TEXT DEFAULT '',
            created_at REAL NOT NULL,
            FOREIGN KEY (session_id) REFERENCES sessions(id)
        );
        CREATE INDEX IF NOT EXISTS idx_messages_session
            ON messages(session_id, created_at);
    """)
    conn.commit()
    conn.close()


def create_session(title=""):
    conn = get_db()
    sid = str(uuid.uuid4())[:8]
    now = time.time()
    conn.execute(
        "INSERT INTO sessions (id, title, created_at, updated_at) VALUES (?, ?, ?, ?)",
        (sid, title or f"会话 {datetime.fromtimestamp(now).strftime('%m-%d %H:%M')}", now, now),
    )
    conn.commit()
    conn.close()
    return sid


def save_message(session_id, role, content, model=""):
    conn = get_db()
    now = time.time()
    conn.execute(
        "INSERT INTO messages (session_id, role, content, model, created_at) VALUES (?, ?, ?, ?, ?)",
        (session_id, role, content, model, now),
    )
    conn.execute(
        "UPDATE sessions SET updated_at = ?, message_count = message_count + 1 WHERE id = ?",
        (now, session_id),
    )
    # 历史截断
    conn.execute(
        """DELETE FROM messages WHERE id IN (
            SELECT id FROM messages WHERE session_id = ? ORDER BY created_at DESC
            LIMIT -1 OFFSET ?
        )""",
        (session_id, MAX_SESSION_HISTORY * 2),
    )
    conn.commit()
    conn.close()


def get_session_list(limit=20):
    conn = get_db()
    rows = conn.execute(
        "SELECT id, title, created_at, updated_at, message_count FROM sessions ORDER BY updated_at DESC LIMIT ?",
        (limit,),
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_session_messages(session_id, limit=50):
    conn = get_db()
    rows = conn.execute(
        "SELECT role, content, model, created_at FROM messages WHERE session_id = ? ORDER BY created_at ASC LIMIT ?",
        (session_id, limit),
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def delete_session(session_id):
    conn = get_db()
    conn.execute("DELETE FROM messages WHERE session_id = ?", (session_id,))
    conn.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
    conn.commit()
    conn.close()


# ── 模型定义 ────────────────────────────────────────────────────────────
class Message(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    model: str
    messages: list[Message]
    stream: bool = True
    session_id: str | None = None


# ── Agent 路由 ─────────────────────────────────────────────────────────
async def route_to_agent(model: str, messages: list[dict], stream: bool):
    """向目标 agent 转发请求，返回流式或完整响应。"""
    if model not in AGENTS:
        raise HTTPException(400, f"未知模型 '{model}'。可选: {', '.join(AGENTS)}")

    base = AGENTS[model]["base_url"]
    url = f"{base}/v1/chat/completions"

    body = {
        "model": model,
        "messages": messages,
        "stream": stream,
    }

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=300)) as session:
        async with session.post(url, json=body) as resp:
            if resp.status != 200:
                err_text = await resp.text()
                raise HTTPException(resp.status, f"Agent 返回错误: {err_text[:300]}")

            if stream:
                return await _forward_stream(resp)
            else:
                return await resp.json()


async def _forward_stream(response):
    """透传 SSE 流。（async generator，不能 return value）"""
    async for line in response.content:
        if line:
            decoded = line.decode("utf-8", errors="ignore").strip()
            if decoded:
                yield decoded + "\n\n"


# ── FastAPI 应用 ────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Hermes Gateway", version="0.1.0", lifespan=lifespan)


def check_auth(req: Request):
    if API_KEY:
        auth = req.headers.get("Authorization", "")
        if auth != f"Bearer {API_KEY}":
            raise HTTPException(401, "Unauthorized")


# ── API 端点 ───────────────────────────────────────────────────────────
@app.get("/v1/models")
async def list_models():
    return {
        "object": "list",
        "data": [
            {
                "id": k,
                "object": "model",
                "created": int(time.time()),
                "owned_by": "private",
                "description": v["description"],
            }
            for k, v in AGENTS.items()
        ],
    }


@app.post("/v1/chat/completions")
async def chat_completions(req: ChatRequest, request: Request):
    check_auth(request)

    # 会话管理
    session_id = req.session_id
    if session_id:
        conn = get_db()
        exists = conn.execute("SELECT 1 FROM sessions WHERE id = ?", (session_id,)).fetchone()
        conn.close()
        if not exists:
            raise HTTPException(404, f"会话 {session_id} 不存在")
    else:
        session_id = create_session()

    # 构建历史 + 新消息
    history = []
    if session_id:
        msgs = get_session_messages(session_id)
        for m in msgs:
            history.append({"role": m["role"], "content": m["content"]})

    all_messages = history + [{"role": m.role, "content": m.content} for m in req.messages]

    # 保留最后 N 轮的上下文窗口
    recent = all_messages[-20:]  # 最多 20 条

    if req.stream:

        async def generate():
            try:
                async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=300)
                ) as session:
                    url = f"{AGENTS[req.model]['base_url']}/v1/chat/completions"
                    body = {
                        "model": req.model,
                        "messages": recent,
                        "stream": True,
                    }
                    async with session.post(url, json=body) as resp:
                        if resp.status != 200:
                            err = await resp.text()
                            yield f"data: {json.dumps({'error': err[:200]})}\n\n"
                            return

                        full = ""
                        async for line in resp.content:
                            if line:
                                decoded = line.decode("utf-8", errors="ignore").strip()
                                if decoded:
                                    yield decoded + "\n"
                                    if decoded.startswith("data: ") and "[DONE]" not in decoded:
                                        try:
                                            p = json.loads(decoded[6:])
                                            d = p.get("choices", [{}])[0].get("delta", {})
                                            if "content" in d:
                                                full += d["content"]
                                        except json.JSONDecodeError:
                                            pass

                    # 保存对话
                    save_message(session_id, "user", req.messages[-1].content, req.model)
                    if full.strip():
                        save_message(session_id, "assistant", full.strip(), req.model)

            except Exception as e:
                yield f"data: {json.dumps({'error': str(e)[:200]})}\n\n"

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    else:
        # 非流式
        result = await route_to_agent(req.model, recent, False)
        content = result.get("choices", [{}])[0].get("message", {}).get("content", "")

        save_message(session_id, "user", req.messages[-1].content, req.model)
        if content.strip():
            save_message(session_id, "assistant", content.strip(), req.model)

        return {
            "id": f"chatcmpl-{int(time.time())}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": req.model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content.strip()},
                    "finish_reason": "stop",
                }
            ],
            "session_id": session_id,
        }


# ── 会话管理 API ──────────────────────────────────────────────────────
@app.get("/api/sessions")
async def list_sessions(limit: int = Query(20, le=100)):
    return {"data": get_session_list(limit)}


@app.get("/api/sessions/{session_id}")
async def get_session(session_id: str):
    msgs = get_session_messages(session_id)
    if not msgs:
        raise HTTPException(404, "会话不存在")
    return {"session_id": session_id, "messages": msgs}


@app.delete("/api/sessions/{session_id}")
async def remove_session(session_id: str):
    delete_session(session_id)
    return {"ok": True}


# ── 管理面板 ────────────────────────────────────────────────────────────
@app.get("/ui", response_class=HTMLResponse)
async def admin_ui():
    html_path = Path(__file__).parent / "ui.html"
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


# ── 启动 ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000

    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
