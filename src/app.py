# -*- coding: utf-8 -*-
"""CLI entry point for bili-live-mcp.

  python -m src.app serve [--transport streamable-http|stdio] [--host 0.0.0.0] [--port 8766] [--token ...]
  python -m src.app login [--config config.yaml]
  python -m src.app check [--config config.yaml] [--room 12345]
"""

from __future__ import annotations

import argparse
import asyncio
import shutil
import sys
from typing import List, Optional

from . import __version__
from .asr import XASREngine
from .bili.api import BiliAPI, BiliAPIError
from .bili.auth import check_login, ensure_login, load_cookies
from .bili.session import create_session
from .config import Config, RoomSpec, load_config
from .mcp_server import run_server_async
from .util.log import get_logger, setup_logging

logger = get_logger("app")


def _prepare(args) -> Config:
    cfg = load_config(getattr(args, "config", None))
    if getattr(args, "room", None):
        cfg.app.rooms = [RoomSpec(room_id=int(args.room))]
    if getattr(args, "transport", None):
        cfg.mcp.transport = args.transport
    if getattr(args, "host", None):
        cfg.mcp.host = args.host
    if getattr(args, "port", None):
        cfg.mcp.port = int(args.port)
    if getattr(args, "path", None):
        cfg.mcp.path = args.path
    if getattr(args, "token", None) is not None:
        cfg.mcp.auth_token = args.token
    errors = cfg.validate()
    if errors:
        raise ValueError("invalid config:\n  - " + "\n  - ".join(errors))
    cfg.ensure_dirs()
    setup_logging(cfg.app.log_level, cfg.log_path)
    return cfg


def cmd_serve(args) -> int:
    cfg = _prepare(args)
    logger.info("bili-live-mcp %s: %s", __version__, cfg.summary())
    try:
        return asyncio.run(run_server_async(cfg))
    except KeyboardInterrupt:
        return 0


async def _login_async(cfg: Config) -> int:
    cookies = load_cookies(cfg.cookie_path)
    session = await create_session(cfg, cookies)
    try:
        ok, uname, mid = await ensure_login(session, cfg, interactive=True)
        if ok:
            print(f"Login OK: {uname} (mid={mid}), saved to {cfg.cookie_path}")
            return 0
        print("Login failed")
        return 1
    finally:
        await session.close()


def cmd_login(args) -> int:
    cfg = _prepare(args)
    return asyncio.run(_login_async(cfg))


async def _check_async(cfg: Config, room: int) -> int:
    print(f"\nbili-live-mcp {__version__}")
    print(f"  {cfg.summary()}\n")

    ok_all = True
    ffmpeg_path = shutil.which("ffmpeg")
    if ffmpeg_path:
        print(f"  [ OK ] ffmpeg        {ffmpeg_path}")
    else:
        print("  [FAIL] ffmpeg        not found in PATH")
        ok_all = False

    asr = XASREngine(cfg)
    asr_problems = asr.check_assets()
    if not asr_problems:
        print(f"  [ OK ] X-ASR model   {asr.describe()}")
    else:
        print(f"  [FAIL] X-ASR model   {asr_problems[0]}")
        ok_all = False

    cookies = load_cookies(cfg.cookie_path)
    session = await create_session(cfg, cookies)
    try:
        is_login, uname, mid = await check_login(session)
        if is_login:
            print(f"  [ OK ] Bilibili auth {uname} (mid={mid})")
        else:
            print(
                f"  [WARN] Bilibili auth anonymous (optional; run `python -m src.app login` "
                f"for unmasked danmaku usernames and better anti-risk resilience)"
            )

        if room > 0:
            api = BiliAPI(session, cfg)
            try:
                init = await api.room_init(room)
                info = await api.room_info(init.room_id)
                print(
                    f"  [ OK ] Room probe    room={init.room_id} live={info.is_live} "
                    f"uname={info.uname} title={info.title}"
                )
            except BiliAPIError as exc:
                print(f"  [FAIL] Room probe    {exc}")
                ok_all = False
    finally:
        await session.close()

    print("\nCheck passed." if ok_all else "\nSome critical checks failed.")
    return 0 if ok_all else 1


def cmd_check(args) -> int:
    cfg = _prepare(args)
    room = int(args.room) if args.room else (cfg.app.rooms[0].room_id if cfg.app.rooms else 0)
    return asyncio.run(_check_async(cfg, room))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bili-live-mcp",
        description="Bilibili live stream perception and danmaku MCP server",
    )
    parser.add_argument("--version", action="version", version=f"bili-live-mcp {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="Run the MCP server")
    serve.add_argument("--config", default=None, help="Optional YAML config path")
    serve.add_argument(
        "--transport",
        choices=["streamable-http", "stdio"],
        default=None,
        help="MCP transport (default: streamable-http)",
    )
    serve.add_argument("--host", default=None, help="Bind host for streamable-http")
    serve.add_argument("--port", type=int, default=None, help="Bind port for streamable-http")
    serve.add_argument("--path", default=None, help="MCP HTTP endpoint path (default: /mcp)")
    serve.add_argument("--token", default=None, help="Bearer auth token (overrides MCP_AUTH_TOKEN)")
    serve.add_argument("--room", type=int, default=None, help="Pre-follow a room on startup")
    serve.set_defaults(func=cmd_serve)

    login = sub.add_parser("login", help="QR-code login to Bilibili (saves data/cookies.json)")
    login.add_argument("--config", default=None)
    login.set_defaults(func=cmd_login)

    check = sub.add_parser("check", help="Check ffmpeg, X-ASR model, cookies, and optional room API")
    check.add_argument("--config", default=None)
    check.add_argument("--room", type=int, default=None)
    check.set_defaults(func=cmd_check)
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")  # type: ignore[union-attr]
        except Exception:  # noqa: BLE001
            pass
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (ValueError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
