# bili-live-mcp

**English** | [简体中文](README.zh-CN.md)

**Model Context Protocol (MCP)** server that gives AI agents (Pi, DeepSeek Harness, Claude, Cursor, custom agents) real-time perception, archived session history, and danmaku interaction for Bilibili live streams:

- **Audio -> Text (Local CPU X-ASR)**: pulls pure-audio FLV streams via `ffmpeg`, decodes Chinese/English speech locally with `sherpa-onnx` + X-ASR (`segment` VAD mode or low-latency `stream` mode) — no GPU and no paid ASR API required.
- **Live Danmaku & SuperChat**: WBI-signed Bilibili WebSocket (`blivedm` + anti-`-352` patch), merged chronologically with speech transcripts and protected against SC eviction.
- **On-Demand Video Frames**: captures downscaled JPEG frames only when requested (or optionally on an interval) to minimize cloud bandwidth.
- **Archived Session History**: automatically checkpoints and archives speech transcripts, danmaku, and SuperChats to disk (`data/sessions/`) so agents can review or search past broadcasts even after the stream ends.
- **Agent-Driven Danmaku Sending**: optional `send_danmaku` tool supporting normal danmaku and `reply_mid` viewer replies with structured `error_code` / `retryable` classification.
- **Cloud-Ready Daemon**: runs 24/7 over **Streamable HTTP** with Bearer token authentication, persistent followed-room recovery across restarts, and `/healthz` health checks, plus local **stdio** support.

> Extracted from [AnoneX2/bilibot-live](https://github.com/AnoneX2/bilibot-live) with all autonomous LLM/prompt/reply-engine/web-panel components stripped out, exposing live stream perception, session history, and explicit agent-driven danmaku sending via MCP.

---

## MCP Tools

| Tool | Purpose |
|---|---|
| `get_room_info(room_id)` | Lightweight metadata lookup (online status, title, streamer, area, viewer count, `live_time` or `null` when offline) without following or starting streams. |
| `follow_room(room_id, alias="", asr_mode="", enable_periodic_frame=None)` | Add a room to this MCP server's local observation list (does NOT modify your Bilibili account follow list; persisted across restarts in `data/followed_rooms.json`). **Default limit: up to 3 concurrent followed rooms** (configurable via `BILI_MCP_MAX_ROOMS` or `app.max_concurrent_rooms` in `config.yaml`). Polls while offline and starts ASR + danmaku automatically when live. |
| `unfollow_room(room_id)` | Remove a room from this MCP server's local observation list, close `ffmpeg`/WS, save session archive, and free a slot. |
| `list_followed_rooms()` | List all followed rooms, live/offline state, stream health, buffered counts, and your Bilibili account (`uname`/`uid`). |
| `get_live_snapshot(room_id, window_sec=300, since_ts=0, since_seq=0, max_danmaku=50, max_chars=6000, include_frame=False, fresh_frame=False, format="text")` | Fetch merged chronological `[主播]` + `[弹幕]`/`[SC]` timeline + lossless `latest_seq` / `latest_ts` cursors + current account `uname`/`uid`. `format`: `text` (default, compact with viewer UIDs), `json`, or `both`. |
| `get_live_frame(room_id, fresh=True, return_format="image")` | Capture a JPEG frame (works on both followed and unfollowed live rooms). `return_format`: `image` (MCP `ImageContent`), `file` (saved path), or `base64` (JSON). |
| `send_danmaku(room_id, message, reply_mid=0)` | Send a normal or `reply_mid` danmaku (requires `data/cookies.json`); returns structured `ok`, `error_code`, `retryable`, `bili_code`, and `bili_message` so agents avoid blind retry loops. |
| `search_live_history(room_id, query="", kind="all", limit=20, order="desc")` | Substring search or `query=""` list-all by `kind` across the current live buffer; `order`: `desc` (newest first, default) or `asc` (oldest first). |
| `list_sessions(room_id=0, query="", days=7, limit=20)` | List sessions on disk with `session_state` (`observing` \| `archived`), `streamer`, `alias`, `title`, `live_time`, `observed_*` span, and counts. |
| `get_session_timeline(session_id, start_min=0, duration_min=30, after_ts=0, cursor="", include_danmaku=False, include_super_chats=True, max_chars=8000, max_danmaku=80, format="text")` | Read chronological slices of a session (`start_min` is relative to `observed_started_at`). Follow `next_cursor` for lossless pagination; `counts.omitted_danmaku` reports regular danmaku capped by `max_danmaku`. `format`: `text` (default), `json`, or `both`. |
| `search_sessions(query="", room_id=0, session_id="", kind="all", days=7, limit=30, order="desc")` | Substring search or `query=""` list-all across sessions (`order`: `desc` newest first or `asc` oldest first); returns `session_id` + `offset_min` to pair with `get_session_timeline`. |

**Resources**:
- `bili://rooms` — JSON status of followed rooms
- `bili://room/{room_id}/timeline` — rendered timeline text for a followed room
- `bili://sessions` — JSON summary of recent archived live sessions

---

## Quick Start: Overseas Cloud Server (Docker)

### Requirements
- Long-running Linux container (`linux/amd64` recommended, `python:3.12-slim` glibc base — do **not** use Alpine or Serverless/FaaS).
- **RAM**: minimum 1.5 GB, recommended **2 GB+** (X-ASR ONNX + runtime uses ~700 MB–1.1 GB).
- **CPU**: 1–2 vCPU (no GPU required).
- **Disk**: 2 GB+ persistent volume for `/app/data` (stores ~587 MB X-ASR model, `cookies.json`, and session archives).

### Deploy with Docker Compose

```bash
cp .env.example .env
# Edit .env and set a strong random MCP_AUTH_TOKEN (e.g. `openssl rand -hex 32`)

docker compose up -d --build
docker compose logs -f
```

On first boot, `container_entrypoint.py` automatically downloads and SHA-256 verifies `chunk-1920ms-model` (~587 MiB) from **Hugging Face** (set `XASR_DOWNLOAD_SOURCE=modelscope` if deploying in mainland China).

Verify health:
```bash
curl http://127.0.0.1:8766/healthz
```

> By default `docker-compose.yml` requires a non-empty `MCP_AUTH_TOKEN` and binds only to `127.0.0.1:8766` on the host. Put Caddy / Nginx / Cloudflare Tunnel in front of `127.0.0.1:8766` for HTTPS, or connect over Tailscale / WireGuard. Optionally set `BILI_MCP_ALLOWED_HOSTS=your-domain.example` to enable strict Host/Origin DNS rebinding checks behind your reverse proxy.

### Optional: Bilibili Login Cookie (Recommended for Overseas Servers)
Anonymous viewing works, but Bilibili masks danmaku usernames and applies stricter `-352` risk checks on datacenter IPs. To add a login cookie:
1. Run `python -m src.app login` on your local machine to scan the QR code and generate `data/cookies.json`.
2. Copy `data/cookies.json` into the server's `./data/cookies.json` (`chmod 600`).
3. Restart the container (`docker compose restart`).

---

## Connecting Agents (Pi / DeepSeek Harness / MCP Clients)

### Streamable HTTP (Recommended for Cloud Server)

Endpoint: `https://your-domain.example/mcp`  
Header: `Authorization: Bearer <MCP_AUTH_TOKEN>`

Example MCP client config:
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

If your harness only supports `stdio` MCP servers, bridge to your cloud instance with `mcp-remote`:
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

### Local Stdio Mode

```bash
python -m venv .venv
# Activate venv, install requirements.txt, download X-ASR model (see MODELS.md)
python -m src.app check
python -m src.app serve --transport stdio
```

> All console logs go strictly to `stderr` so `stdout` JSON-RPC framing is never corrupted.

---

## Configuration & Environment Variables

Works out of the box without `config.yaml` (copy `config.example.yaml` to `config.yaml` for file-based configuration). Key environment variables:

| Variable | Default | Description |
|---|---|---|
| `MCP_AUTH_TOKEN` | *(required on non-loopback)* | Bearer token required for `/mcp` requests; non-loopback startup fails if empty |
| `BIND_IP` | `127.0.0.1` | Host interface published by `docker-compose.yml` |
| `PORT` / `BILI_MCP_PORT` | `8766` | HTTP listen port |
| `BILI_MCP_HOST` | `127.0.0.1` (`0.0.0.0` in Docker) | Bind address inside process |
| `BILI_MCP_ALLOWED_HOSTS` | *(empty)* | Comma-separated Host allowlist enabling strict DNS rebinding protection behind reverse proxies |
| `BILI_MCP_TRANSPORT` | `streamable-http` | `streamable-http` or `stdio` |
| `BILI_MCP_ROOMS` | *(empty)* | Comma-separated room IDs to follow automatically on boot |
| `BILI_MCP_MAX_ROOMS` | `3` | Max concurrent followed rooms (default `3` slots to protect shared CPU X-ASR; change via `.env` `BILI_MCP_MAX_ROOMS` or `app.max_concurrent_rooms` in `config.yaml`, with env taking precedence) |
| `BILI_MCP_IDLE_UNFOLLOW_SEC` | `0` | Auto-unfollow rooms idle for N seconds (`0` = disabled, keep `0` for 24/7 following; alias `BILI_MCP_IDLE_UNWATCH_SEC` also supported) |
| `BILI_MCP_RETENTION_DAYS` | `7` | Days to retain archived sessions & transcripts (`0` = keep forever) |
| `ASR_MODE` | `segment` | `segment` (VAD) or `stream` (low latency) |
| `XASR_THREADS` | `2` | ONNX Runtime CPU threads |
| `XASR_DOWNLOAD_SOURCE` | `huggingface` | `huggingface` (overseas) or `modelscope` (China) |

---

## License

MIT License — see [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
