# -*- coding: utf-8 -*-
"""Configuration loader: YAML -> dataclass, with cloud-friendly env overrides."""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from .util.log import get_logger

log = get_logger("config")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONFIG_NAME = "config.yaml"


@dataclass
class RoomSpec:
    room_id: int
    alias: str = ""
    enabled: bool = True
    asr_mode: Optional[str] = None
    enable_periodic_frame: Optional[bool] = None

    def display(self) -> str:
        return f"{self.alias}({self.room_id})" if self.alias else str(self.room_id)


@dataclass
class AppConfig:
    # Optional pre-followed rooms on startup; can be empty when rooms are managed via MCP tools.
    rooms: List[RoomSpec] = field(default_factory=list)
    log_level: str = "INFO"
    log_dir: str = "logs"
    data_dir: str = "data"
    # Retention for transcript jsonl & session archives; 0 = keep forever.
    retention_days: int = 7
    # Guardrail for CPU-bound shared X-ASR decoding lock.
    max_concurrent_rooms: int = 3
    # Auto-unfollow rooms that haven't been queried for N seconds (0 = disabled).
    idle_unfollow_sec: float = 0.0


@dataclass
class BiliConfig:
    cookie_file: str = "data/cookies.json"
    user_agent: str = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/122.0 Safari/537.36"
    )
    http_timeout_sec: float = 15.0


@dataclass
class ASRConfig:
    # stream  = low-latency streaming decode
    # segment = VAD-segmented decode (filters pure BGM)
    mode: str = "segment"
    xasr_model_dir: str = "data/models/xasr"
    xasr_chunk_ms: int = 1920
    # Default 2 threads fits 2-vCPU cloud containers well.
    xasr_threads: int = 2
    max_workers: int = 1
    filter_hallucination: bool = True
    max_audio_sec: float = 12.0
    merge_wait_sec: float = 1.2
    merge_gap_max_sec: float = 2.5


@dataclass
class StreamConfig:
    refresh_sec: int = 1800
    stall_timeout_sec: float = 15.0
    # Periodic frame capture is disabled by default for cloud bandwidth efficiency;
    # agents can still request fresh frames on demand via get_live_frame / get_live_snapshot.
    enable_periodic_frame: bool = False
    frame_interval_sec: float = 45.0
    frame_ttl_sec: float = 180.0
    audio_qn: int = 80
    qn: int = 250
    image_max_side: int = 768
    # If Android pure-audio endpoint returns no ptype=1 FLV (e.g., API drift or regional CDN),
    # fall back to standard web stream with ffmpeg -vn.
    audio_only_fallback: bool = True


@dataclass
class VadConfig:
    sample_rate: int = 16000
    min_rms: int = 210
    noise_factor: float = 3.2
    start_ms: int = 60
    silence_ms: int = 1000
    min_speech_ms: int = 900
    max_speech_ms: int = 12000
    pre_roll_ms: int = 400


@dataclass
class ContextConfig:
    # 0 = full current live session; >0 = trailing N seconds.
    transcript_window_sec: float = 0.0
    danmaku_window_sec: float = 0.0
    max_danmaku: int = 80
    max_chars: int = 8000
    history_danmaku: int = 0
    # Per-session in-memory & archive caps (SCs are stored separately and never evicted by danmaku).
    session_transcript_limit: int = 6000
    session_danmaku_limit: int = 5000
    session_super_chat_limit: int = 1000


LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "[::1]"})


def is_loopback_host(host: str) -> bool:
    return (host or "").strip().lower() in LOOPBACK_HOSTS


@dataclass
class MCPConfig:
    transport: str = "streamable-http"  # streamable-http | stdio
    # Safe default: bind loopback locally. Set BILI_MCP_HOST=0.0.0.0 + MCP_AUTH_TOKEN for cloud.
    host: str = "127.0.0.1"
    port: int = 8766
    path: str = "/mcp"
    # Bearer token for streamable-http; REQUIRED when binding to non-loopback hosts.
    auth_token: str = ""
    # Explicit opt-in to disable the non-loopback auth requirement (NOT recommended on public networks).
    allow_insecure_no_auth: bool = False
    # Optional Host allowlist for DNS rebinding protection behind reverse proxies (e.g. ["bili-mcp.example.com"]).
    allowed_hosts: List[str] = field(default_factory=list)
    allowed_origins: List[str] = field(default_factory=list)
    stateless_http: bool = False


@dataclass
class Config:
    app: AppConfig = field(default_factory=AppConfig)
    bili: BiliConfig = field(default_factory=BiliConfig)
    asr: ASRConfig = field(default_factory=ASRConfig)
    stream: StreamConfig = field(default_factory=StreamConfig)
    vad: VadConfig = field(default_factory=VadConfig)
    context: ContextConfig = field(default_factory=ContextConfig)
    mcp: MCPConfig = field(default_factory=MCPConfig)

    config_path: str = ""

    def path(self, rel: str) -> Path:
        p = Path(rel)
        return p if p.is_absolute() else PROJECT_ROOT / p

    @property
    def data_path(self) -> Path:
        return self.path(self.app.data_dir)

    @property
    def log_path(self) -> Path:
        return self.path(self.app.log_dir)

    @property
    def cookie_path(self) -> Path:
        return self.path(self.bili.cookie_file)

    @property
    def followed_rooms_path(self) -> Path:
        return self.data_path / "followed_rooms.json"

    def ensure_dirs(self) -> None:
        for p in (self.data_path, self.log_path, self.path(self.asr.xasr_model_dir)):
            p.mkdir(parents=True, exist_ok=True)

    def active_rooms(self) -> List[RoomSpec]:
        return [r for r in self.app.rooms if r.enabled]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "app": asdict(self.app),
            "bili": asdict(self.bili),
            "asr": asdict(self.asr),
            "stream": asdict(self.stream),
            "vad": asdict(self.vad),
            "context": asdict(self.context),
            "mcp": asdict(self.mcp),
        }

    @staticmethod
    def _is_int(val: Any) -> bool:
        return isinstance(val, int) and not isinstance(val, bool)

    @staticmethod
    def _is_num(val: Any) -> bool:
        return isinstance(val, (int, float)) and not isinstance(val, bool)

    def validate(self) -> List[str]:
        errors: List[str] = []
        if not self._is_int(self.app.max_concurrent_rooms) or self.app.max_concurrent_rooms < 1:
            errors.append("app.max_concurrent_rooms must be an integer >= 1")
        if not self._is_num(self.app.idle_unfollow_sec) or self.app.idle_unfollow_sec < 0:
            errors.append("app.idle_unfollow_sec must be a number >= 0")
        if not self._is_int(self.vad.sample_rate) or self.vad.sample_rate != 16000:
            errors.append("vad.sample_rate must be 16000 (required by X-ASR)")
        if (
            not self._is_int(self.vad.min_speech_ms)
            or not self._is_int(self.vad.max_speech_ms)
            or self.vad.max_speech_ms <= self.vad.min_speech_ms
        ):
            errors.append("vad.max_speech_ms must be > vad.min_speech_ms")
        if self.asr.mode not in {"stream", "segment"}:
            errors.append(f"asr.mode invalid: {self.asr.mode} (expected stream/segment)")
        if not self._is_int(self.asr.xasr_chunk_ms) or self.asr.xasr_chunk_ms not in (160, 480, 960, 1920):
            errors.append("asr.xasr_chunk_ms must be one of 160/480/960/1920")
        if not self._is_int(self.asr.xasr_threads) or not (1 <= self.asr.xasr_threads <= 32):
            errors.append("asr.xasr_threads must be an integer in 1..32")
        if not self._is_num(self.asr.merge_wait_sec) or self.asr.merge_wait_sec < 0.2:
            errors.append("asr.merge_wait_sec must be >= 0.2")
        if (
            not self._is_num(self.asr.merge_gap_max_sec)
            or (self._is_num(self.asr.merge_wait_sec) and self.asr.merge_gap_max_sec <= self.asr.merge_wait_sec)
        ):
            errors.append("asr.merge_gap_max_sec must be > asr.merge_wait_sec")
        if not self._is_int(self.stream.image_max_side) or self.stream.image_max_side < 64:
            errors.append("stream.image_max_side must be an integer >= 64")
        if self.mcp.transport not in {"streamable-http", "stdio"}:
            errors.append(f"mcp.transport invalid: {self.mcp.transport}")
        if not self._is_int(self.mcp.port) or not (1 <= self.mcp.port <= 65535):
            errors.append("mcp.port must be an integer in 1..65535")
        if not isinstance(self.mcp.host, str) or not self.mcp.host.strip():
            errors.append("mcp.host must be a non-empty string")
        elif (
            self.mcp.transport == "streamable-http"
            and not is_loopback_host(self.mcp.host)
            and not self.mcp.auth_token
            and not self.mcp.allow_insecure_no_auth
        ):
            errors.append(
                f"refusing to bind streamable-http to non-loopback host '{self.mcp.host}' without MCP_AUTH_TOKEN. "
                "Set MCP_AUTH_TOKEN (recommended), bind to 127.0.0.1, or explicitly set "
                "mcp.allow_insecure_no_auth=true (BILI_MCP_ALLOW_INSECURE_NO_AUTH=1) on a trusted private network."
            )
        if not isinstance(self.mcp.allowed_hosts, list) or not all(
            isinstance(x, str) and x.strip() for x in self.mcp.allowed_hosts
        ):
            errors.append("mcp.allowed_hosts must be a list of non-empty strings")
        if not isinstance(self.mcp.allowed_origins, list) or not all(
            isinstance(x, str) and x.strip() for x in self.mcp.allowed_origins
        ):
            errors.append("mcp.allowed_origins must be a list of non-empty strings")
        for spec in self.app.rooms:
            if not self._is_int(spec.room_id) or spec.room_id <= 0:
                errors.append(f"invalid room_id: {spec.room_id}")
            if spec.asr_mode and spec.asr_mode not in {"stream", "segment"}:
                errors.append(f"invalid room asr_mode: {spec.asr_mode}")
        return errors

    def summary(self) -> str:
        rooms = ", ".join(r.display() for r in self.active_rooms()) or "(dynamic)"
        return (
            f"transport={self.mcp.transport} bind={self.mcp.host}:{self.mcp.port}{self.mcp.path} "
            f"auth={'on' if self.mcp.auth_token else 'off'} "
            f"rooms=[{rooms}] max_rooms={self.app.max_concurrent_rooms} "
            f"asr=xasr/{self.asr.mode}/chunk-{self.asr.xasr_chunk_ms}ms/{self.asr.xasr_threads}t"
        )


def _filter_known(cls, data: Dict[str, Any]) -> Dict[str, Any]:
    known = {f.name for f in fields(cls)}
    unknown = set(data) - known
    if unknown:
        raise ValueError(f"{cls.__name__} unknown config keys: {sorted(unknown)}")
    return {k: v for k, v in data.items() if k in known}


def _parse_rooms(raw: Any) -> List[RoomSpec]:
    rooms: List[RoomSpec] = []
    if raw is None:
        return rooms
    if not isinstance(raw, list):
        raise ValueError("app.rooms must be a list")
    for item in raw:
        if isinstance(item, (int, str)):
            rooms.append(RoomSpec(room_id=int(item)))
        elif isinstance(item, dict):
            rooms.append(RoomSpec(**_filter_known(RoomSpec, item)))
        else:
            raise ValueError(f"app.rooms invalid item type: {type(item)}")
    return rooms


def _apply_env(cfg: Config) -> None:
    if v := os.environ.get("BILI_MCP_ROOMS"):
        ids = [x.strip() for x in v.split(",") if x.strip()]
        cfg.app.rooms = [RoomSpec(room_id=int(x)) for x in ids]
    if v := os.environ.get("BILI_MCP_LOG_LEVEL"):
        cfg.app.log_level = v.strip().upper()
    if v := os.environ.get("BILI_MCP_MAX_ROOMS"):
        cfg.app.max_concurrent_rooms = int(v)
    if v := (os.environ.get("BILI_MCP_IDLE_UNFOLLOW_SEC") or os.environ.get("BILI_MCP_IDLE_UNWATCH_SEC")):
        cfg.app.idle_unfollow_sec = float(v)
    if v := os.environ.get("BILI_MCP_RETENTION_DAYS"):
        cfg.app.retention_days = int(v)
    if v := os.environ.get("BILI_MCP_DATA_DIR"):
        cfg.app.data_dir = v.strip()
    if v := os.environ.get("BILI_MCP_LOG_DIR"):
        cfg.app.log_dir = v.strip()
    if v := os.environ.get("BILI_COOKIE_FILE"):
        cfg.bili.cookie_file = v.strip()
    if v := os.environ.get("ASR_MODE"):
        cfg.asr.mode = v.strip()
    if v := os.environ.get("XASR_CHUNK_MS"):
        cfg.asr.xasr_chunk_ms = int(v)
    if v := os.environ.get("XASR_THREADS"):
        cfg.asr.xasr_threads = int(v)
    if v := os.environ.get("BILI_MCP_TRANSPORT"):
        cfg.mcp.transport = v.strip()
    if v := (os.environ.get("BILI_MCP_HOST") or os.environ.get("HOST")):
        cfg.mcp.host = v.strip()
    if v := (os.environ.get("PORT") or os.environ.get("SERVER_PORT") or os.environ.get("BILI_MCP_PORT")):
        cfg.mcp.port = int(v)
    if v := os.environ.get("BILI_MCP_PATH"):
        cfg.mcp.path = v.strip()
    if v := os.environ.get("MCP_AUTH_TOKEN"):
        cfg.mcp.auth_token = v.strip()
    if v := os.environ.get("BILI_MCP_ALLOW_INSECURE_NO_AUTH"):
        cfg.mcp.allow_insecure_no_auth = v.strip().lower() in {"1", "true", "yes", "on"}
    if v := os.environ.get("BILI_MCP_ALLOWED_HOSTS"):
        cfg.mcp.allowed_hosts = [x.strip() for x in v.split(",") if x.strip()]
    if v := os.environ.get("BILI_MCP_ALLOWED_ORIGINS"):
        cfg.mcp.allowed_origins = [x.strip() for x in v.split(",") if x.strip()]
    if v := os.environ.get("BILI_MCP_PERIODIC_FRAME"):
        cfg.stream.enable_periodic_frame = v.strip().lower() in {"1", "true", "yes", "on"}


def build_config(raw: Dict[str, Any]) -> Config:
    if not isinstance(raw, dict):
        raise ValueError("config root must be a mapping")
    known_sections = {f.name for f in fields(Config)} - {"config_path"}
    unknown = set(raw) - known_sections
    if unknown:
        raise ValueError(f"unknown config sections: {sorted(unknown)}")
    app_raw = dict(raw.get("app") or {})
    rooms = _parse_rooms(app_raw.pop("rooms", None))
    # Backward-compatible config key alias
    if "idle_unwatch_sec" in app_raw and "idle_unfollow_sec" not in app_raw:
        app_raw["idle_unfollow_sec"] = app_raw.pop("idle_unwatch_sec")
    else:
        app_raw.pop("idle_unwatch_sec", None)
    return Config(
        app=AppConfig(rooms=rooms, **_filter_known(AppConfig, app_raw)),
        bili=BiliConfig(**_filter_known(BiliConfig, raw.get("bili") or {})),
        asr=ASRConfig(**_filter_known(ASRConfig, raw.get("asr") or {})),
        stream=StreamConfig(**_filter_known(StreamConfig, raw.get("stream") or {})),
        vad=VadConfig(**_filter_known(VadConfig, raw.get("vad") or {})),
        context=ContextConfig(**_filter_known(ContextConfig, raw.get("context") or {})),
        mcp=MCPConfig(**_filter_known(MCPConfig, raw.get("mcp") or {})),
    )


def load_config(path: Optional[str] = None, *, apply_env: bool = True) -> Config:
    """Load config from YAML if present, otherwise use defaults + env overrides."""
    cfg_path: Optional[Path] = None
    if path:
        cfg_path = Path(path)
        if not cfg_path.exists():
            raise FileNotFoundError(f"config file not found: {cfg_path}")
    else:
        default = PROJECT_ROOT / CONFIG_NAME
        if default.exists():
            cfg_path = default

    if cfg_path is not None:
        with open(cfg_path, "r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}
        cfg = build_config(raw)
        cfg.config_path = str(cfg_path)
    else:
        cfg = Config()
        cfg.config_path = ""

    if apply_env:
        _apply_env(cfg)

    errors = cfg.validate()
    if errors:
        raise ValueError("invalid config:\n  - " + "\n  - ".join(errors))
    return cfg
