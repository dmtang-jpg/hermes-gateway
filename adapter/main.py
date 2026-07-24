#!/usr/bin/env python3
"""Agent Adapter — Hermes / Claude CLI → OpenAI 兼容 API  实战版 v4

将本地 CLI Agent 包装为 OpenAI 兼容的 /v1/chat/completions 端点，
供 Hermes Gateway、Open WebUI、One‑API 等上游调用。

实战要点：
  • ThreadPoolExecutor 绕开 Python 3.14 asyncio pipe 死锁
  • 自动剥离 http_proxy，国内 API 不走 VPN
  • 120s 闲置超时 + 并发上限 3，不让 CLI 进程失控
  • 全量 ANSI / Hermes TUI / 日志级别 / 系统警告过滤
  • 参数传入 prompt，不碰 stdin
  • 双模型路由，加模型只改 MODELS 字典
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import logging
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

# ═══════════════════════════════════════════════════════════════════════
# 配  置  区
# ═══════════════════════════════════════════════════════════════════════

@dataclass
class Config:
    host: str = "0.0.0.0"
    port: int = 8001
    log_level: str = "info"
    max_concurrency: int = 3
    stream_idle_timeout: float = 120.0
    max_prompt_len: int = 200_000
    history_turns: int = 10
    models: dict = field(default_factory=lambda: {
        "hermes-linux": {"desc": "Hermes Agent (Linux)"},
        "claude-linux": {"desc": "Claude Code (Linux)"},
        "hermes-wsl":   {"desc": "Hermes Agent (WSL)"},
    })


cfg = Config()

# ═══════════════════════════════════════════════════════════════════════
# FastAPI 应用
# ═══════════════════════════════════════════════════════════════════════

app = FastAPI(title="Agent Adapter", version="4.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
logger = logging.getLogger("adapter")

# ═══════════════════════════════════════════════════════════════════════
# 输出清洗
# ═══════════════════════════════════════════════════════════════════════

_ansi_re = re.compile(r"\x1B(?:[@-Z\\-_]|\\[[0-?]*[ -/]*[@-~])")
_tui_re = re.compile(
    r"^\s*("
    r"⠙|⠹|⠼|⠶|⠧|⠿|⠛|⠻|⣿"           # spinner
    r"|>>>|──|━━|╭|╰|│|├|└|┌|┐|┘|┴|┬|┼"  # 框线
    r"|●|○|■|□|▪|▫|▸|▹|~~>|→|✓|✗"        # 符号
    r"|INFO|WARN|ERRO|DEBU|SPIN|TRACE"     # 日志级别
    r"|Warning|session_id|Session ID|Model:|Provider:"  # 系统前缀
    r"):?.*$", re.MULTILINE,
)


def clean_line(raw: str) -> str:
    text = _ansi_re.sub("", raw)
    text = _tui_re.sub("", text)
    return text.strip()


# ═══════════════════════════════════════════════════════════════════════
# Prompt 构建
# ═══════════════════════════════════════════════════════════════════════

def build_prompt(messages: list[dict]) -> str:
    if not messages:
        return ""
    last = messages[-1].get("content", "")
    hist = messages[:-1][-cfg.history_turns:]
    if not hist:
        return last
    ctx = [f"{m.get('role', 'user').upper()}: {m.get('content', '')}" for m in hist]
    full = "历史上下文:\n" + "\n".join(ctx) + f"\n\n最新问题: {last}"
    if len(full) <= cfg.max_prompt_len:
        return full
    budget = cfg.max_prompt_len - len(last) - 200
    kept, rem = [], budget
    for line in reversed(ctx):
        if len(line) + 1 <= rem:
            kept.insert(0, line)
            rem -= len(line) + 1
        else:
            kept.insert(0, line[:rem])
            break
    return "历史上下文:\n" + "\n".join(kept) + f"\n\n最新问题: {last}"


# ═══════════════════════════════════════════════════════════════════════
# 进程管理
# ═══════════════════════════════════════════════════════════════════════

_semaphore = asyncio.Semaphore(cfg.max_concurrency)


def _make_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
    env.setdefault("PYTHONUNBUFFERED", "1")
    env.setdefault("TERM", "dumb")
    return env


def _build_cmd(model: str, prompt: str) -> list[str]:
    if model.startswith("claude"):
        return ["npx", "claude", "-p", prompt, "--dangerously-skip-permissions"]
    return ["hermes", "chat", "-q", prompt, "-Q"]


async def stream_agent(cmd_args: list[str]):
    created = int(time.time())
    queue: asyncio.Queue[bytes | None] = asyncio.Queue()
    loop = asyncio.get_running_loop()
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)

    def _worker():
        try:
            proc = subprocess.Popen(
                cmd_args, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                env=_make_env(),
            )
            for raw_line in iter(proc.stdout.readline, b""):
                queue.put_nowait(raw_line)
            proc.stdout.close()
            proc.wait()
        except Exception:
            logger.exception("子进程异常")
        finally:
            queue.put_nowait(None)

    loop.run_in_executor(executor, _worker)

    def _sse(content=None, finish=None):
        d = {}
        if content is not None:
            d["content"] = content
        return f"data: {json.dumps({'id':f'chatcmpl-{created}','object':'chat.completion.chunk','created':created,'model':'agent-model','choices':[{'index':0,'delta':d,'finish_reason':finish}]}, ensure_ascii=False)}\n\n"

    try:
        while True:
            try:
                raw = await asyncio.wait_for(queue.get(), timeout=cfg.stream_idle_timeout)
            except asyncio.TimeoutError:
                yield _sse(finish="stop")
                yield "data: [DONE]\n\n"
                return
            if raw is None:
                break
            text = clean_line(raw.decode("utf-8", errors="replace"))
            if not text:
                continue
            yield _sse(content=text + "\n")
    except GeneratorExit:
        executor.shutdown(wait=False)
        return
    finally:
        executor.shutdown(wait=False)

    yield _sse(finish="stop")
    yield "data: [DONE]\n\n"


# ═══════════════════════════════════════════════════════════════════════
# API 端点
# ═══════════════════════════════════════════════════════════════════════

class Message(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    model: str
    messages: list[Message]
    stream: bool = True


@app.get("/v1/models")
async def list_models():
    return {
        "object": "list",
        "data": [
            {"id": k, "object": "model", "created": int(time.time()), "owned_by": "private"}
            for k in cfg.models
        ],
    }


@app.post("/v1/chat/completions")
async def chat_completions(req: ChatRequest):
    if req.model not in cfg.models:
        raise HTTPException(400, f"未知模型 '{req.model}'。可用: {', '.join(cfg.models)}")

    prompt = build_prompt([{"role": m.role, "content": m.content} for m in req.messages])
    cmd = _build_cmd(req.model, prompt)

    async def generate():
        async with _semaphore:
            async for chunk in stream_agent(cmd):
                yield chunk

    if not req.stream:
        full = ""
        async for chunk in generate():
            if chunk.startswith("data: ") and "[DONE]" not in chunk:
                try:
                    d = json.loads(chunk[6:]).get("choices", [{}])[0].get("delta", {})
                    if "content" in d:
                        full += d["content"]
                except json.JSONDecodeError:
                    pass
        return {
            "id": f"chatcmpl-{int(time.time())}",
            "object": "chat.completion", "created": int(time.time()),
            "model": req.model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": full.strip()}, "finish_reason": "stop"}],
        }

    return StreamingResponse(
        generate(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/health")
async def health():
    return {"status": "ok", "version": "4.0.0", "models": list(cfg.models),
            "concurrency": cfg.max_concurrency, "timeout_s": cfg.stream_idle_timeout}


@app.get("/")
async def root():
    return {"service": "Agent Adapter", "version": "4.0.0",
            "docs": "/docs", "health": "/health",
            "models": "/v1/models", "chat": "POST /v1/chat/completions"}


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else cfg.port
    uvicorn.run(app, host=cfg.host, port=port, log_level=cfg.log_level)
