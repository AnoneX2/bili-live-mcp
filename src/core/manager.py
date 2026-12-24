# -*- coding: utf-8 -*-
"""Dynamic multi-room observer manager sharing BiliAPI, HTTP session, and X-ASR."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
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
        self._followed_specs: Dict[int, Dict[str, Any]] = {}
        self._lock = asyncio.Lock()
        self._state_write_lock = threading.Lock()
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

        # Restore startup rooms: explicit config/env rooms first, then persisted followed_rooms.json
        saved_entries = await asyncio.to_thread(self._load_followed_rooms_sync)
        startup_entries: List[Dict[str, Any]] = []
        seen_ids: set[int] = set()
        for spec in self._cfg.active_rooms():
            rid = int(spec.room_id)
            if rid in seen_ids:
                continue
            seen_ids.add(rid)
            startup_entries.append(
                {
                    "room_id": rid,
                    "alias": spec.alias,
                    "asr_mode": spec.asr_mode,
                    "enable_periodic_frame": spec.enable_periodic_frame,
                    "source": "config",
                }
            )
        for entry in saved_entries:
            rid = int(entry["room_id"])
            input_rid = int(entry.get("input_room_id") or rid)
            if rid in seen_ids or input_rid in seen_ids:
                continue
            seen_ids.add(rid)
            seen_ids.add(input_rid)
            startup_entries.append({**entry, "source": "persisted"})

        restored_from_disk = 0
        for entry in startup_entries:
            try:
                res = await self.follow_room(
                    int(entry["room_id"]),
                    alias=str(entry.get("alias") or ""),
                    asr_mode=entry.get("asr_mode"),
                    enable_periodic_frame=entry.get("enable_periodic_frame"),
                    wait_sec=0.0,
                    _persist=False,
                    _followed_at=entry.get("followed_at"),
                    _input_room_id=entry.get("input_room_id"),
                )
                if entry.get("source") == "persisted" and not res.get("already_following"):
                    restored_from_disk += 1
            except RoomLimitError as exc:
                logger.warning("启动恢复房间达到并发上限，停止恢复剩余房间: %s", exc)
                break
            except Exception as exc:  # noqa: BLE001
                logger.error("启动恢复房间 %s 失败: %s", entry.get("room_id"), exc)

        logger.info(
            "RoomManager 已启动（login=%s, followed=%d, restored=%d, max_rooms=%d）",
            f"{uname}({mid})" if is_login else "anonymous",
            len(self._observers),
            restored_from_disk,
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
        self._followed_specs.clear()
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

    # ---------------------------------------------------------------- Followed Rooms Persistence

    def _load_followed_rooms_sync(self) -> List[Dict[str, Any]]:
        path = self._cfg.followed_rooms_path
        if not path.is_file():
            return []
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("读取持久化关注列表 %s 失败: %s", path, exc)
            return []
        if not isinstance(raw, dict):
            return []
        items = raw.get("rooms")
        if not isinstance(items, list):
            return []
        valid: List[Dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            try:
                rid = int(item.get("room_id") or 0)
            except (TypeError, ValueError):
                continue
            if rid <= 0:
                continue
            mode = item.get("asr_mode")
            if mode not in (None, "stream", "segment"):
                mode = None
            periodic = item.get("enable_periodic_frame")
            if periodic is not None and not isinstance(periodic, bool):
                periodic = None
            try:
                input_rid = int(item.get("input_room_id") or rid)
            except (TypeError, ValueError):
                input_rid = rid
            try:
                followed_at = float(item["followed_at"]) if item.get("followed_at") is not None else None
            except (TypeError, ValueError):
                followed_at = None
            valid.append(
                {
                    "room_id": rid,
                    "input_room_id": input_rid if input_rid > 0 else rid,
                    "alias": str(item.get("alias") or "").strip()[:64],
                    "asr_mode": mode,
                    "enable_periodic_frame": periodic,
                    "followed_at": followed_at,
                }
            )
        return valid

    def _save_followed_rooms_sync(self, records: List[Dict[str, Any]]) -> bool:
        path = self._cfg.followed_rooms_path
        payload = {
            "version": 1,
            "updated_at": round(time.time(), 3),
            "rooms": records,
        }
        data = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
        with self._state_write_lock:
            tmp_path: Optional[str] = None
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=str(path.parent),
                    prefix=".followed_rooms.",
                    suffix=".tmp",
                    delete=False,
                ) as f:
                    tmp_path = f.name
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, path)
                tmp_path = None
                return True
            except OSError as exc:
                logger.warning("保存持久化关注列表 %s 失败: %s", path, exc)
                return False
            finally:
                if tmp_path:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass

    # ---------------------------------------------------------------- Follow / Unfollow

    async def follow_room(
        self,
        room_id: int,
        *,
        alias: str = "",
        asr_mode: Optional[str] = None,
        enable_periodic_frame: Optional[bool] = None,
        wait_sec: float = 2.5,
        _persist: bool = True,
        _followed_at: Optional[float] = None,
        _input_room_id: Optional[int] = None,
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
            orig_input_rid = int(_input_room_id) if (_input_room_id and int(_input_room_id) > 0) else rid
            obs.input_room_id = orig_input_rid
            self._observers[canonical] = obs
            self._alias_index[rid] = canonical
            self._alias_index[orig_input_rid] = canonical
            self._followed_specs[canonical] = {
                "room_id": canonical,
                "input_room_id": orig_input_rid,
                "alias": alias or "",
                "asr_mode": asr_mode,
                "enable_periodic_frame": enable_periodic_frame,
                "followed_at": round(float(_followed_at if _followed_at is not None else time.time()), 3),
            }
            obs.start()
            persisted = True
            if _persist:
                persisted = await asyncio.to_thread(
                    self._save_followed_rooms_sync, list(self._followed_specs.values())
                )

        if wait_sec > 0:
            await obs.wait_initial_state(timeout=wait_sec)
        result: Dict[str, Any] = {
            "already_following": False,
            "persisted": persisted,
            "room": obs.status(),
        }
        if not persisted:
            result["warning"] = (
                "failed to persist followed_rooms.json; room is active in memory only and may be lost on restart"
            )
        return result

    async def unfollow_room(self, room_id: int) -> Dict[str, Any]:
        rid = int(room_id)
        async with self._lock:
            obs = self._find_observer(rid)
            if obs is None:
                return {"stopped": False, "reason": f"room {rid} is not currently followed"}
            canonical = obs.room_id
            self._observers.pop(canonical, None)
            self._observers.pop(obs.input_room_id, None)
            self._followed_specs.pop(canonical, None)
            self._followed_specs.pop(obs.input_room_id, None)
            stale_keys = [k for k, v in self._alias_index.items() if v == canonical or k == rid]
            for k in stale_keys:
                self._alias_index.pop(k, None)
            persisted = await asyncio.to_thread(
                self._save_followed_rooms_sync, list(self._followed_specs.values())
            )

        summary = obs.status()
        await obs.stop()
        summary["state"] = "stopped"
        result: Dict[str, Any] = {"stopped": True, "persisted": persisted, "room": summary}
        if not persisted:
            result["warning"] = (
                "failed to persist followed_rooms.json; room stopped in memory but may be restored on restart"
            )
        return result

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
        since_seq: Optional[int] = None,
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
            since_seq=since_seq,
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
            logger.info("room=%s 发送弹幕成功 len=%d reply_mid=%s", canonical, len(message), reply_mid)
            logger.debug("room=%s 发送弹幕正文: %s", canonical, message[:80])
            return out

        out["error_code"] = res.error_code
        out["error"] = res.bili_message or res.error_code
        out["retryable"] = res.retryable
        if res.error_code == "delivery_unknown":
            out["delivery_unknown"] = True
        out["bili_code"] = res.bili_code
        out["bili_message"] = res.bili_message
        if "\n" in message or "\r" in message:
            out["contains_newline"] = True
        logger.warning(
            "room=%s 发送弹幕失败 code=%s retryable=%s bili_code=%s len=%d",
            canonical,
            res.error_code,
            res.retryable,
            res.bili_code,
            len(message),
        )
        logger.debug("room=%s 发送弹幕失败详情 bili_msg=%s", canonical, res.bili_message)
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
