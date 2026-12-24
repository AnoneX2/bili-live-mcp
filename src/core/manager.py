# -*- coding: utf-8 -*-
"""Dynamic multi-room observer manager sharing BiliAPI, HTTP session, and X-ASR."""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from ..asr.xasr_engine import XASREngine
from ..bili.api import BiliAPI, BiliAPIError, normalize_live_time
from ..bili.auth import ensure_login, load_cookies
from ..bili.session import create_session
from ..config import Config, RoomSpec
from ..live.stream import StreamResolver
from ..live.video import Frame, FrameGrabber
from ..retention import PRUNE_INTERVAL_SEC, prune as prune_records
from ..util.log import get_logger
from .observer import RoomObserver
from .sessions import SessionStore

logger = get_logger("core.manager")


class RoomLimitError(RuntimeError):
    """Raised when max_concurrent_rooms limit is reached."""

    def __init__(self, limit: int, active_rooms: List[int]):
        self.limit = limit
        self.active_rooms = active_rooms
        super().__init__(
            f"已达到最大并发关注房间数上限 ({limit})，当前正在关注: {active_rooms}。"
            "请先调用 unfollow_room 释放一个房间后再试。"
        )


class ASRUnavailableError(RuntimeError):
    """Raised when local X-ASR model assets are missing or unreadable."""


class RoomManager:
    """Owns shared runtime resources and manages dynamically followed live rooms."""

    def __init__(self, cfg: Config, *, asr: Optional[XASREngine] = None):
        self._cfg = cfg
        self._asr: XASREngine = asr or XASREngine(cfg)
        self._sessions = SessionStore(cfg)
        self._session: Optional[aiohttp.ClientSession] = None
        self._api: Optional[BiliAPI] = None
        self._observers: Dict[int, RoomObserver] = {}
        self._alias_index: Dict[int, int] = {}  # short_room_id -> canonical room_id
        self._lock = asyncio.Lock()
        self._stop = asyncio.Event()
        self._bg_tasks: List[asyncio.Task] = []
        self._started = False
        self.started_at: float = time.time()
        self.logged_in: bool = False
        self.account_uname: str = ""
        self.account_uid: int = 0

    @property
    def cfg(self) -> Config:
        return self._cfg

    @property
    def api(self) -> BiliAPI:
        if self._api is None:
            raise RuntimeError("RoomManager has not been started")
        return self._api

    @property
    def asr(self) -> XASREngine:
        return self._asr

    @property
    def sessions(self) -> SessionStore:
        return self._sessions

    async def start(self, *, warmup_asr: bool = True) -> None:
        if self._started:
            return
        self._cfg.ensure_dirs()
        self._stop.clear()
        self.started_at = time.time()

        try:
            await asyncio.to_thread(prune_records, self._cfg, None, True)
        except Exception as exc:  # noqa: BLE001
            logger.warning("启动清理旧记录失败: %s", exc)

        cookies = load_cookies(self._cfg.cookie_path)
        self._session = await create_session(self._cfg, cookies)
        is_login, uname, mid = await ensure_login(self._session, self._cfg, interactive=False)
        self.logged_in, self.account_uname, self.account_uid = is_login, uname, mid

        self._api = BiliAPI(self._session, self._cfg)
        self._api.uid, self._api.uname = mid, uname
        self._started = True

        if warmup_asr:
            problems = self._asr.check_assets()
            if problems:
                logger.warning("ASR 模型暂不可用（稍后 follow_room 会失败）: %s", "; ".join(problems))
            else:
                self._bg_tasks.append(
                    asyncio.create_task(self._warmup_asr_safe(), name="asr-warmup")
                )

        self._bg_tasks.append(asyncio.create_task(self._retention_loop(), name="retention"))
        if self._cfg.app.idle_unfollow_sec > 0:
            self._bg_tasks.append(asyncio.create_task(self._idle_reaper_loop(), name="idle-reaper"))

        for spec in self._cfg.active_rooms():
            try:
                await self.follow_room(
                    spec.room_id,
                    alias=spec.alias,
                    asr_mode=spec.asr_mode,
                    enable_periodic_frame=spec.enable_periodic_frame,
                    wait_sec=0.0,
                )
            except Exception as exc:  # noqa: BLE001
                logger.error("启动预配房间 %s 失败: %s", spec.display(), exc)

        logger.info(
            "RoomManager 已启动（login=%s, pre_followed=%d, max_rooms=%d）",
            f"{uname}({mid})" if is_login else "anonymous",
            len(self._observers),
            self._cfg.app.max_concurrent_rooms,
        )

    async def _warmup_asr_safe(self) -> None:
        try:
            await self._asr.warmup()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("ASR 后台预热失败: %s", exc)

    async def close(self) -> None:
        self._stop.set()
        for task in self._bg_tasks:
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

        observers = list(self._observers.values())
        self._observers.clear()
        self._alias_index.clear()
        if observers:
            await asyncio.gather(*(obs.stop() for obs in observers), return_exceptions=True)

        self._asr.close()
        if self._session is not None:
            await self._session.close()
            self._session = None
        self._api = None
        self._started = False
        logger.info("RoomManager 已停止")

    # ---------------------------------------------------------------- Room Lookup

    def _find_observer(self, room_id: int) -> Optional[RoomObserver]:
        rid = int(room_id)
        if rid in self._observers:
            return self._observers[rid]
        canonical = self._alias_index.get(rid)
        if canonical is not None:
            return self._observers.get(canonical)
        return None

    async def get_room_info(self, room_id: int) -> Dict[str, Any]:
        init = await self.api.room_init(int(room_id))
        info = await self.api.room_info(init.room_id)
        obs = self._find_observer(init.room_id) or self._find_observer(int(room_id))
        return {
            "room_id": init.room_id,
            "input_room_id": int(room_id),
            "streamer_uid": info.uid or init.uid,
            "streamer": info.uname,
            "title": info.title,
            "area_name": info.area_name,
            "online": info.online,
            "live_status": info.live_status,
            "is_live": info.is_live,
            "live_time": normalize_live_time(info.live_time),
            "is_followed": obs is not None,
        }

    # ---------------------------------------------------------------- Follow / Unfollow

    async def follow_room(
        self,
        room_id: int,
        *,
        alias: str = "",
        asr_mode: Optional[str] = None,
        enable_periodic_frame: Optional[bool] = None,
        wait_sec: float = 2.5,
    ) -> Dict[str, Any]:
        rid = int(room_id)
        if rid <= 0:
            raise ValueError(f"invalid room_id: {room_id}")
        if asr_mode is not None and asr_mode not in {"stream", "segment"}:
            raise ValueError(f"invalid asr_mode: {asr_mode} (expected 'stream' or 'segment')")

        async with self._lock:
            existing = self._find_observer(rid)
            if existing is not None:
                existing.touch()
                return {"already_following": True, "room": existing.status()}

            canonical = rid
            try:
                init = await self.api.room_init(rid)
                canonical = init.room_id
                existing = self._observers.get(canonical)
                if existing is not None:
                    self._alias_index[rid] = canonical
                    existing.touch()
                    return {"already_following": True, "room": existing.status()}
            except BiliAPIError as exc:
                logger.warning("follow_room(%s) 预解析失败，交由 observer 重试: %s", rid, exc)

            limit = self._cfg.app.max_concurrent_rooms
            if len(self._observers) >= limit:
                active_ids = sorted(self._observers.keys())
                raise RoomLimitError(limit, active_ids)

            problems = self._asr.check_assets()
            if problems:
                logger.error("X-ASR 模型不可用: %s", "; ".join(problems))
                raise ASRUnavailableError("X-ASR model assets are not ready on the server")

            spec = RoomSpec(
                room_id=canonical,
                alias=alias,
                asr_mode=asr_mode,
                enable_periodic_frame=enable_periodic_frame,
            )
            assert self._session is not None
            obs = RoomObserver(
                self._cfg,
                spec,
                api=self.api,
                session=self._session,
                asr=self._asr,
            )
            obs.input_room_id = rid
            self._observers[canonical] = obs
            self._alias_index[rid] = canonical
            obs.start()

        if wait_sec > 0:
            await obs.wait_initial_state(timeout=wait_sec)
        return {"already_following": False, "room": obs.status()}

    async def unfollow_room(self, room_id: int) -> Dict[str, Any]:
        rid = int(room_id)
        async with self._lock:
            obs = self._find_observer(rid)
            if obs is None:
                return {"stopped": False, "reason": f"room {rid} is not currently followed"}
            canonical = obs.room_id
            self._observers.pop(canonical, None)
            self._observers.pop(obs.input_room_id, None)
            stale_keys = [k for k, v in self._alias_index.items() if v == canonical or k == rid]
            for k in stale_keys:
                self._alias_index.pop(k, None)

        summary = obs.status()
        await obs.stop()
        summary["state"] = "stopped"
        return {"stopped": True, "room": summary}

    def list_rooms(self) -> List[Dict[str, Any]]:
        return [obs.status() for obs in self._observers.values()]

    def active_session_ids(self) -> set[str]:
        """Return session_ids for observers currently in live state."""
        ids: set[str] = set()
        for obs in self._observers.values():
            sid = getattr(obs, "current_session_id", None)
            if sid:
                ids.add(sid)
        return ids

    # ---------------------------------------------------------------- Context / Frame / Search

    def get_snapshot(
        self,
        room_id: int,
        *,
        window_sec: float = 300.0,
        since_ts: Optional[float] = None,
        max_danmaku: int = 50,
        max_chars: int = 6000,
        output_format: str = "text",
    ) -> Dict[str, Any]:
        obs = self._find_observer(int(room_id))
        if obs is None:
            raise KeyError(
                f"room {room_id} is not being followed. Call follow_room({room_id}) first."
            )
        return obs.get_snapshot(
            window_sec=window_sec,
            since_ts=since_ts,
            max_danmaku=max_danmaku,
            max_chars=max_chars,
            output_format=output_format,
        )

    async def get_frame(
        self,
        room_id: int,
        *,
        fresh: bool = True,
        timeout: float = 10.0,
    ) -> Tuple[Optional[Frame], Dict[str, Any]]:
        """Grab a live frame. Works for both followed rooms and ad-hoc unfollowed live rooms."""
        rid = int(room_id)
        obs = self._find_observer(rid)
        if obs is not None:
            if not obs.is_live:
                return None, {
                    "ok": False,
                    "room_id": obs.room_id,
                    "error_code": "room_offline",
                    "error": f"room is currently {obs.state}",
                    "retryable": False,
                }
            frame = await obs.grab_frame(fresh=fresh, timeout=timeout)
            if frame is None:
                return None, {
                    "ok": False,
                    "room_id": obs.room_id,
                    "error_code": "frame_capture_failed",
                    "error": "failed to capture frame from live stream",
                    "retryable": True,
                }
            return frame, {
                "ok": True,
                "room_id": obs.room_id,
                "title": obs.title,
                "streamer": obs.uname,
                "ts": frame.ts,
                "width": frame.width,
                "height": frame.height,
                "bytes": len(frame.jpeg),
                "source": "followed_observer",
            }

        # One-shot frame capture without starting ASR/danmaku
        init = await self.api.room_init(rid)
        if not init.is_live:
            return None, {
                "ok": False,
                "room_id": init.room_id,
                "error_code": "room_offline",
                "error": "room is offline",
                "retryable": False,
            }
        resolver = StreamResolver(self.api, self._cfg, init.room_id, qn=self._cfg.stream.qn, role="单次抓帧")

        async def _provider() -> str:
            return (await resolver.get()).url

        grabber = FrameGrabber(self._cfg, init.room_id, _provider, on_dead_url=resolver.mark_bad)
        frame = await grabber.grab(timeout=timeout)
        if frame is None:
            return None, {
                "ok": False,
                "room_id": init.room_id,
                "error_code": "frame_capture_failed",
                "error": "failed to capture frame from live stream",
                "retryable": True,
            }
        return frame, {
            "ok": True,
            "room_id": init.room_id,
            "ts": frame.ts,
            "width": frame.width,
            "height": frame.height,
            "bytes": len(frame.jpeg),
            "source": "one_shot",
        }

    async def send_danmaku(
        self,
        room_id: int,
        message: str,
        *,
        reply_mid: int = 0,
    ) -> Dict[str, Any]:
        """Send a danmaku (normal or replying to reply_mid) as-is and classify Bilibili's result."""
        rid = int(room_id)
        if rid <= 0:
            raise ValueError("room_id must be a positive integer")
        if int(reply_mid) < 0:
            raise ValueError("reply_mid must be >= 0")
        if not message:
            return {
                "ok": False,
                "room_id": rid,
                "error_code": "empty_message",
                "retryable": False,
                "error": "message must not be empty",
                "account": self.account_info(),
            }

        obs = self._find_observer(rid)
        if obs is not None:
            canonical = obs.room_id
        else:
            init = await self.api.room_init(rid)
            canonical = init.room_id

        res = await self.api.send_danmaku(
            canonical,
            message,
            reply_mid=int(reply_mid) if int(reply_mid) > 0 else None,
        )
        out: Dict[str, Any] = {
            "ok": res.ok,
            "room_id": canonical,
            "message": message,
            "account": self.account_info(),
        }
        if int(reply_mid) > 0:
            out["reply_mid"] = int(reply_mid)

        if res.ok:
            logger.info("room=%s 发送弹幕成功 (reply_mid=%s): %s", canonical, reply_mid, message[:80])
            return out

        out["error_code"] = res.error_code
        out["error"] = res.bili_message or res.error_code
        out["retryable"] = res.retryable
        out["bili_code"] = res.bili_code
        out["bili_message"] = res.bili_message
        if "\n" in message or "\r" in message:
            out["contains_newline"] = True
        logger.warning(
            "room=%s 发送弹幕失败 code=%s retryable=%s bili_code=%s bili_msg=%s",
            canonical,
            res.error_code,
            res.retryable,
            res.bili_code,
            res.bili_message,
        )
        return out

    def search_history(
        self,
        room_id: int,
        query: str = "",
        *,
        kind: str = "all",
        limit: int = 20,
        order: str = "desc",
    ) -> Dict[str, Any]:
        obs = self._find_observer(int(room_id))
        if obs is None:
            raise KeyError(
                f"room {room_id} is not being followed. Call follow_room({room_id}) first."
            )
        hits = obs.search_history(query, kind=kind, limit=limit, order=order)
        return {
            "room_id": obs.room_id,
            "query": query,
            "kind": kind,
            "order": order,
            "count": len(hits),
            "hits": hits,
        }

    def account_info(self) -> Dict[str, Any]:
        return {
            "logged_in": self.logged_in,
            "uid": self.account_uid,
            "uname": self.account_uname,
        }

    def health(self) -> Dict[str, Any]:
        return {
            "status": "ok" if self._started else "starting",
            "uptime_sec": round(time.time() - self.started_at, 1),
            "logged_in": self.logged_in,
            "asr_loaded": self._asr._model is not None,
            "asr_assets_ok": not bool(self._asr.check_assets()),
            "followed_rooms": len(self._observers),
            "max_concurrent_rooms": self._cfg.app.max_concurrent_rooms,
        }

    # ---------------------------------------------------------------- Maintenance Loops

    async def _retention_loop(self) -> None:
        interval = max(600.0, float(PRUNE_INTERVAL_SEC))
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=interval)
                return
            except asyncio.TimeoutError:
                pass
            try:
                await asyncio.to_thread(prune_records, self._cfg)
            except Exception as exc:  # noqa: BLE001
                logger.warning("清理旧记录失败: %s", exc)

    async def _idle_reaper_loop(self) -> None:
        idle_limit = float(self._cfg.app.idle_unfollow_sec)
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=60.0)
                return
            except asyncio.TimeoutError:
                pass
            now = time.time()
            stale_ids = [
                rid
                for rid, obs in list(self._observers.items())
                if (now - obs.last_access_ts) > idle_limit
            ]
            for rid in stale_ids:
                logger.info("room=%s 超过 %.0fs 未被查询，自动取消关注以释放资源", rid, idle_limit)
                await self.unfollow_room(rid)
