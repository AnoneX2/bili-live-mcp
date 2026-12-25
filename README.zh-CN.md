# bili-live-mcp

[English](README.md) | **简体中文**

基于 **Model Context Protocol (MCP)** 的 B 站直播实时感知与弹幕交互服务，可接入 Pi、DeepSeek Harness、Claude、Cursor 及自定义 AI Agent，让 Agent 实时听懂主播说话、读懂弹幕与画面、回看历史场次并按需发送弹幕：

- **语音转文字（本地 CPU X-ASR）**：通过 `ffmpeg` 拉取纯音频 FLV 流，使用 `sherpa-onnx` + X-ASR 在本地 CPU 完成中英双语识别（支持 `segment` VAD 断句过滤纯 BGM 或低延迟 `stream` 流式模式），无需 GPU 和付费 ASR API。
- **实时弹幕与醒目留言（SC）**：基于 WBI 签名的 B 站弹幕 WebSocket（`blivedm` + `-352` 防风控补丁），与主播语音按时间轴合并；SC 独立缓冲防止被刷屏弹幕顶掉。
- **按需直播抓帧**：仅在 Agent 请求时抓取缩放后的 JPEG 画面（也支持按需开启定时缓存），大幅节省云服务器带宽。
- **跨场次历史存档与检索**：直播期间定期落盘并在下播时归档完整语音、弹幕与 SC（`data/sessions/`），主播下播后或隔天仍可询问 Agent「昨晚那场直播聊了啥」。
- **可控弹幕发送**：支持普通弹幕与指定 `reply_mid` 回复观众，返回结构化的 `ok`、`error_code`、`retryable`、`bili_code` 与 `bili_message`（网络超时标记为 `delivery_unknown` 且 `retryable: false`，避免 Agent 盲目重发）。
- **云端常驻与持久化**：支持 24/7 **Streamable HTTP**（带 Bearer Token 鉴权、跨站 `Origin` / DNS Rebinding 防护、关注列表持久化跨重启自动恢复与 `/healthz` 健康检查），同时兼容本地 **stdio** 模式。

> 源自 [AnoneX2/bilibot-live](https://github.com/AnoneX2/bilibot-live)，剥离了自主 LLM / Prompt / 自动回复引擎与 Web 面板，聚焦为给 AI Agent 调用的 B 站直播感知、历史回溯与显式弹幕发送 MCP 服务。

---

## MCP 工具列表

| 工具 | 用途 |
|---|---|
| `get_room_info(room_id)` | 轻量查询直播间元数据（开播状态、标题、主播名、分区、在线人数、`live_time` 未开播为 `null`），不加入关注也不拉流。 |
| `follow_room(room_id, alias="", asr_mode="", enable_periodic_frame=None)` | 将房间加入本 MCP 服务的本地关注列表（**不会**修改 B 站账号关注列表；持久化在 `data/followed_rooms.json` 中重启自动恢复）。**默认最多同时关注 3 个房间**（可通过 `.env` 中的 `BILI_MCP_MAX_ROOMS` 或 `config.yaml` 中的 `app.max_concurrent_rooms` 修改上限）。未开播时定时轮询，开播后自动启动语音转写与弹幕采集。 |
| `unfollow_room(room_id)` | 将房间移出本地关注列表，关闭 `ffmpeg` 与弹幕 WebSocket，归档当前场次并释放并发槽位。 |
| `list_followed_rooms()` | 列出所有本地关注的房间、开播/离线状态、拉流与弹幕健康度、缓冲条数以及当前登录的 B 站账号（`uname`/`uid`）。 |
| `get_live_snapshot(room_id, window_sec=300, since_ts=0, since_seq=0, max_danmaku=50, max_chars=6000, include_frame=False, fresh_frame=False, format="text")` | 获取按时间顺序合并的 `[主播]` + `[弹幕]`/`[SC]` 时间线、无损增量游标 `latest_seq` / `latest_ts` 以及当前账号 `uname`/`uid`。`format` 支持 `text`（默认，含观众 UID）、`json` 或 `both`。 |
| `get_live_frame(room_id, fresh=True, return_format="image")` | 抓取一帧直播画面 JPEG（已关注和未关注的开播房间均可调用）。`return_format` 支持 `image`（MCP `ImageContent`）、`file`（原子落盘路径）或 `base64`（JSON）。 |
| `send_danmaku(room_id, message, reply_mid=0)` | 发送普通弹幕或按 `reply_mid` 回复指定观众（需先配置 `data/cookies.json`）；返回结构化 `ok`、`error_code`、`retryable`、`bili_code`、`bili_message` 防止 Agent 死循环重试。 |
| `search_live_history(room_id, query="", kind="all", limit=20, order="desc")` | 在当前场次内存缓冲中按子串搜索，或传 `query=""` 按 `kind` 列出全部记录；`order` 支持 `desc`（最新优先，默认）或 `asc`（最早优先）。 |
| `list_sessions(room_id=0, query="", days=7, limit=20)` | 列出本地存档场次，包含 `session_state`（`observing` \| `archived`）、`streamer`、`alias`、`title`、`live_time`、实际观测时长 `observed_*` 与条数统计。 |
| `get_session_timeline(session_id, start_min=0, duration_min=30, after_ts=0, cursor="", include_danmaku=False, include_super_chats=True, max_chars=8000, max_danmaku=80, format="text")` | 按时间片分页阅读某场直播时间线（`start_min` 相对该场 `observed_started_at` 计算）。优先使用 `next_cursor` 无损翻页；`counts.omitted_danmaku` 会明确报告因 `max_danmaku` 上限未展示的普通弹幕条数。 |
| `search_sessions(query="", room_id=0, session_id="", kind="all", days=7, limit=30, order="desc")` | 跨场次子串搜索或传 `query=""` 按类型列举；返回 `session_id` + `offset_min`，可直接传给 `get_session_timeline` 展开上下文。 |

**Resources（MCP 资源）**：
- `bili://rooms` — 当前关注房间状态 JSON
- `bili://room/{room_id}/timeline` — 指定关注房间的近期时间线文本
- `bili://sessions` — 近期历史场次摘要 JSON

---

## 快速部署：云服务器（Docker）

### 环境要求
- 常驻 Linux 容器（推荐 `linux/amd64` + `python:3.12-slim` glibc 镜像；**不要**使用 Alpine 或无状态 Serverless/FaaS）。
- **内存**：最低 1.5 GB，推荐 **2 GB+**（X-ASR ONNX 模型与运行时约占 700 MB–1.1 GB）。
- **CPU**：1–2 vCPU（纯 CPU 运行，无需 GPU）。
- **磁盘**：`/app/data` 挂载 2 GB+ 持久化卷（存放约 587 MB 的 X-ASR 模型、`cookies.json`、`followed_rooms.json` 及场次存档）。

### 使用 Docker Compose 启动

```bash
cp .env.example .env
# 编辑 .env，设置强随机 MCP_AUTH_TOKEN（例如 `openssl rand -hex 32`）

docker compose up -d --build
docker compose logs -f
```

首次启动时，`container_entrypoint.py` 会自动从 **Hugging Face** 下载并校验 SHA-256 的 `chunk-1920ms-model`（约 587 MiB）；若部署在中国大陆服务器，可将 `XASR_DOWNLOAD_SOURCE` 设为 `modelscope`。

检查健康状态：
```bash
curl http://127.0.0.1:8766/healthz
```

> 默认 `docker-compose.yml` 强制要求设置非空 `MCP_AUTH_TOKEN`，且宿主机仅绑定 `127.0.0.1:8766`。建议在前面挂 Caddy / Nginx / Cloudflare Tunnel 提供 HTTPS，或通过 Tailscale / WireGuard 内网访问；反代部署时推荐同时设置 `BILI_MCP_ALLOWED_HOSTS=your-domain.example` 开启严格的 Host/Origin DNS Rebinding 防护。

### 可选：配置 B 站登录态 Cookie（海外服务器强烈推荐）
匿名模式可观看直播，但 B 站会对弹幕用户名打码、无法调用 `send_danmaku`，且数据中心 IP 更容易触发 `-352` 风控。配置登录态步骤：
1. 在本机执行 `python -m src.app login` 扫码登录，生成 `data/cookies.json`。
2. 将 `data/cookies.json` 上传到服务器的 `./data/cookies.json` 并收紧权限（`chmod 600`）。
3. 重启服务（`docker compose restart`）。

---

## 接入 AI Agent（Pi / DeepSeek Harness / MCP 客户端）

### Streamable HTTP 模式（云服务器推荐）

Endpoint：`https://your-domain.example/mcp`  
Header：`Authorization: Bearer <MCP_AUTH_TOKEN>`

MCP 客户端配置示例：
```json
{
  "mcpServers": {
    "bili-live": {
      "url": "https://your-domain.example/mcp",
      "headers": {
        "Authorization": "Bearer YOUR_MCP_AUTH_TOKEN"
      }
    }
  }
}
```

如果你的客户端仅支持 `stdio` MCP，可通过 `mcp-remote` 桥接到云端实例：
```json
{
  "mcpServers": {
    "bili-live": {
      "command": "npx",
      "args": [
        "-y",
        "mcp-remote",
        "https://your-domain.example/mcp",
        "--header",
        "Authorization: Bearer YOUR_MCP_AUTH_TOKEN"
      ]
    }
  }
}
```

### 本地 Stdio 模式

```bash
python -m venv .venv
# 激活虚拟环境，安装 requirements.txt，并参考 MODELS.md 下载 X-ASR 模型
python -m src.app check
python -m src.app serve --transport stdio
```

> 所有控制台日志严格输出到 `stderr`，不会污染 `stdout` 的 JSON-RPC 协议帧。

---

## 配置与环境变量

无需 `config.yaml` 即可开箱运行（如需文件配置，可复制 `config.example.yaml` 为 `config.yaml`）。常用环境变量如下：

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `MCP_AUTH_TOKEN` | *（非本机绑定时必填）* | `/mcp` 接口 Bearer 鉴权令牌；非本机地址未设置时会拒绝启动 |
| `BIND_IP` | `127.0.0.1` | `docker-compose.yml` 宿主机监听网卡 |
| `PORT` / `BILI_MCP_PORT` | `8766` | HTTP 监听端口 |
| `BILI_MCP_HOST` | `127.0.0.1`（Docker 内为 `0.0.0.0`） | 进程内绑定地址 |
| `BILI_MCP_ALLOWED_HOSTS` | *（空）* | 逗号分隔的 Host 白名单，用于在反向代理后启用严格 DNS Rebinding 防护 |
| `BILI_MCP_TRANSPORT` | `streamable-http` | `streamable-http` 或 `stdio` |
| `BILI_MCP_ROOMS` | *（空）* | 启动时自动预关注的房间号列表（逗号分隔） |
| `BILI_MCP_MAX_ROOMS` | `3` | 最大并发关注房间数（默认 **3 个关注位置**以保护共享 CPU X-ASR 性能；可在 `.env` 中修改 `BILI_MCP_MAX_ROOMS` 或在 `config.yaml` 中修改 `app.max_concurrent_rooms`，环境变量优先） |
| `BILI_MCP_IDLE_UNFOLLOW_SEC` | `0` | 超过 N 秒未被查询自动取消关注（`0` = 禁用，24/7 常驻关注请保持 `0`；兼容旧名 `BILI_MCP_IDLE_UNWATCH_SEC`） |
| `BILI_MCP_RETENTION_DAYS` | `7` | 历史场次存档与转写记录保留天数（`0` = 永久保留） |
| `ASR_MODE` | `segment` | `segment`（VAD 断句）或 `stream`（低延迟流式） |
| `XASR_THREADS` | `2` | ONNX Runtime CPU 推理线程数 |
| `XASR_DOWNLOAD_SOURCE` | `huggingface` | `huggingface`（海外推荐）或 `modelscope`（国内推荐） |

---

## 开源协议

MIT License — 详见 [LICENSE](LICENSE) 与 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
