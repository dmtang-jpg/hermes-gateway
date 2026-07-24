Hermes Gateway 部署指南
========================

见同目录下完整版：`deploy/guide.md`

快速部署步骤：

```bash
# Linux 主控（114.212.122.10）
mkdir -p ~/agent_gateway ~/agent_adapters
# 复制 gateway/ → ~/agent_gateway/
# 复制 adapter/ → ~/agent_adapters/
# 复制 deploy/*.service → ~/.config/systemd/user/

systemctl --user daemon-reload
systemctl --user enable --now hermes-gateway agent-adapter
sudo loginctl enable-linger $USER

# WSL 副节点（114.212.233.97）
mkdir -p ~/agent_adapters
# 复制 adapter/ → ~/agent_adapters/
pm2 start .venv/bin/python3 --name agent-adapter -- main.py 8001
pm2 save && pm2 startup
```

更多细节参照：https://github.com/dmtang-jpg/hermes-gateway
