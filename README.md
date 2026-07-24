# Hermes Gateway — 私有 Agent 统一入口

将 Hermes / Claude CLI Agent 包装为 OpenAI 兼容 API + 管理面板。

```mermaid
flowchart LR
    Client -->|HTTP| Gateway["Hermes Gateway<br/>:8000"]
    Gateway --> Adapter["Agent Adapter<br/>:8001"]
    Adapter -->|exec| Hermes["Hermes CLI"]
    Adapter -->|exec| Claude["Claude CLI"]
    Gateway --> UI["管理面板<br/>/ui"]
    Gateway --> DB[("SQLite<br/>会话历史")]
```

## 架构

| 组件 | 端口 | 节点 | 用途 |
|------|------|------|------|
| **Hermes Gateway** | 8000 | Linux 主控 | OpenAI 兼容 API + 管理面板 `/ui` + 会话持久化 |
| **Agent Adapter** | 8001 | Linux + WSL | 包装 CLI Agent 为 OpenAI 接口 |
| One-API | 3001 | Linux (Docker) | 备用路由网关 |
| Open WebUI | 3000 | Linux (Docker) | 备用聊天界面 |

## 快速开始

```bash
# 1. 部署 Adapter（每个节点）
cd adapter
pip install -r requirements.txt
python3 main.py 8001

# 2. 部署 Gateway（Linux 主控）
cd gateway
pip install -r requirements.txt
python3 main.py 8000

# 3. 验证
curl http://localhost:8000/v1/models
curl -N http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"hermes-linux","messages":[{"role":"user","content":"hi"}],"stream":true}'
```

浏览器打开 `http://localhost:8000/ui` 查看管理面板。

## 项目结构

```
hermes-gateway/
├── gateway/             # Hermes Gateway（FastAPI + 管理面板）
│   ├── main.py
│   ├── ui.html
│   └── requirements.txt
├── adapter/             # Agent Adapter（CLI → OpenAI API）
│   ├── main.py          # 实战版 v4
│   └── requirements.txt
├── deploy/              # 部署配置
│   ├── guide.md         # 完整部署文档
│   ├── agent-adapter.service
│   └── hermes-gateway.service
├── docker/              # 备用组件
│   └── docker-compose.yml
└── README.md
```

## 特性

- **OpenAI 兼容** — `/v1/chat/completions` + `/v1/models`，任何 OpenAI 客户端无缝对接
- **流式/非流式** — SSE 流式 + 标准 JSON 两种输出
- **多模型路由** — 自动分发到 Hermes Linux / Claude Linux / Hermes WSL
- **会话持久化** — SQLite 自动保存对话历史
- **管理面板** — `/ui` 查看模型状态和会话记录
- **输出清洗** — ANSI 色彩 + TUI spinner + 日志级别全过滤
- **超时保护** — 120s 闲置自动回收，并发上限 3
- **代理隔离** — 自动剥离 http_proxy，国内 API 不走 VPN
- **Dual-node** — Linux 主控 + WSL 副节点

## 技术栈

- **FastAPI** — Python ASGI 框架
- **uvicorn** — 高性能 ASGI 服务器
- **aiohttp** — 异步 HTTP 客户端（Gateway 转发）
- **sqlite3** — 轻量级会话存储
- **Jinja2** — 管理面板模板（可扩展）
