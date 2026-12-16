# UploadV3/handlers/handler.py
"""Merged handlers module (Task A of the refactor).

Consolidates four previously-separate modules:

    handlers/tasks.py     -> TASKS
    handlers/rss.py       -> RSS ENGINE
    handlers/jd.py        -> JDOWNLOADER
    handlers/helper_dl.py -> HYPER DL

Public API preserved under the same names that other modules import:

    from handlers.handler import (
        persist_task, drop_task, resume_interrupted, _requeue,
        RSSRunner,
        JDPipeline, leech_with_jd,
        HyperDLError, hyper_download, CHUNK,
    )

Logging names preserved with four sub-loggers, one per section
(uploadv3.tasks / uploadv3.rss / uploadv3.jd / uploadv3.helper_dl).

Dependency order (no cycles):
    core.config
      -> handlers.database
      -> handlers.resolver
      -> handlers.download / upload / archive
      -> handlers.handler
      -> plugins/*

handlers/ must NEVER import from plugins/. If a cycle ever appears, break
it with a lazy import inside the function and document it here.
"""
from __future__ import annotations

# ==================================================================== stdlib
import asyncio
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any

# ================================================================ third-party
import feedparser
from pyrogram import Client
from pyrogram.file_id import FileId
from pyrogram.raw.functions.upload import GetFile
from pyrogram.raw.types import InputDocumentFileLocation, InputPhotoFileLocation

# ===================================================================== local
from core.config import Config
from handlers.download import humanize_bytes
from handlers.resolver import KNOWN_VIDEO_HOST_RE, unwrap_redirect


# ============================================================ sub-loggers
# Kept per-section so existing log filters / greps keep working.
log_tasks = logging.getLogger("uploadv3.tasks")
log_rss = logging.getLogger("uploadv3.rss")
log_jd = logging.getLogger("uploadv3.jd")
log_hyper = logging.getLogger("uploadv3.helper_dl")


# =====================================================================
# ================================ TASKS ==============================
# =====================================================================
# From handlers/tasks.py — task persistence + resume-on-startup.
# Public API: persist_task, drop_task, resume_interrupted, _requeue.
#
# Cycle break: _requeue lazily imports handlers.upload.TaskManager because
# handlers.upload imports from handlers.download (which imports from
# handlers.resolver — already above us in the chain). Top-level import of
# handlers.upload here would create handlers.upload -> handlers.handler
# -> handlers.upload, which is a cycle.


async def persist_task(bot, task_doc: dict[str, Any]) -> None:
    """Save task state to the database so a crash / redeploy can resume."""
    task_doc["_id"] = task_doc["id"]
    task_doc["updated_at"] = time.time()
    try:
        await bot.db.save_task(task_doc)
    except Exception as exc:  # noqa: BLE001
        log_tasks.warning("Could not persist task %s: %s", task_doc.get("id"), exc)


async def drop_task(bot, task_id: str) -> None:
    try:
        await bot.db.remove_task(task_id)
    except Exception:  # noqa: BLE001
        pass


async def resume_interrupted(bot) -> None:
    """Called on startup — reload interrupted tasks saved in DB and re-queue."""
    try:
        docs = await bot.db.pending_tasks()
    except Exception as exc:  # noqa: BLE001
        log_tasks.warning("resume_interrupted: %s", exc)
        return
    if not docs:
        return
    log_tasks.info("Resuming %d interrupted task(s).", len(docs))
    for doc in docs:
        try:
            await _requeue(bot, doc)
        except Exception as exc:  # noqa: BLE001
            log_tasks.warning("Cannot resume %s: %s", doc.get("_id"), exc)
            await bot.db.remove_task(doc["_id"])


async def _requeue(bot, doc: dict[str, Any]) -> None:
    """Re-create and start a task from a persisted document.

    Only URL-based tasks are resumable — messaging-based tasks whose
    original reply is gone would fail; we skip them.
    """
    if not doc.get("source") or doc["source"].get("type") not in (
            "http", "ytdlp", "direct", "host"):
        raise RuntimeError("Non-URL task cannot auto-resume")
    # Lazy import to break the handlers.handler <-> handlers.upload cycle.
    from handlers.upload import TaskManager
    mgr: TaskManager = bot.tasks
    source = dict(doc["source"])
    task = await mgr.create(
        user_id=int(doc["user_id"]),
        chat_id=int(doc["chat_id"]),
        reply_to=None,
        source=source,
        output_name=doc.get("output_name"),
        archive=bool(doc.get("archive")),
        password=doc.get("password"),
        zip_mode=bool(doc.get("zip_mode")),
        task_id=doc["_id"],
    )
    asyncio.create_task(task.run())
    bot.db.remove_task(doc["_id"])


# =====================================================================
# ============================= RSS ENGINE ============================
# =====================================================================
# From handlers/rss.py — RSS poller + feed dispatcher.
# Public API: RSSRunner.


class RSSRunner:
    """Background poller that turns new feed items into /leech tasks.

    Runs forever until stop() is called. Polls every 60s; per-feed interval
    is read from DB (default 900s). Dead feeds are logged and retried on
    the next tick — the runner itself never dies.
    """

    def __init__(self, bot) -> None:
        self.bot = bot
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        if self._task:
            return
        self._task = asyncio.create_task(self._loop())
        log_rss.info("RSS runner started.")

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self._tick()
            except Exception as exc:  # noqa: BLE001
                log_rss.warning("RSS tick: %s", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=60)
            except asyncio.TimeoutError:
                continue

    async def _tick(self) -> None:
        feeds = await self.bot.db.rss_list()
        now = time.time()
        for feed in feeds:
            if feed.get("paused"):
                continue
            if now - float(feed.get("last_check") or 0) < int(feed.get("interval", 900)):
                continue
            try:
                await self._check_feed(feed)
            except Exception as exc:  # noqa: BLE001
                log_rss.warning("Feed %s failed: %s", feed.get("feed_url"), exc)
            finally:
                await self.bot.db.rss_touch(feed["feed_url"], now)

    async def _check_feed(self, feed: dict) -> None:
        parsed = feedparser.parse(feed["feed_url"])
        for entry in parsed.entries or []:
            guid = entry.get("id") or entry.get("link")
            if not guid:
                continue
            if await self.bot.db.rss_seen(guid):
                continue
            links: list[str] = []
            for enc in entry.get("enclosures", []):
                href = enc.get("href") or enc.get("url")
                if href and (enc.get("type") or "").startswith(
                        ("video/", "audio/", "application/")):
                    links.append(href)
            if entry.get("link"):
                links.append(entry["link"])
            for link in links:
                if not link:
                    continue
                low = link.lower()
                if "magnet:" in low or low.endswith(".torrent"):
                    log_rss.info("RSS: skipping torrent/magnet in %s", guid)
                    continue
                if not self._is_direct_or_supported(link):
                    continue
                try:
                    task = await self.bot.tasks.create(
                        user_id=self.bot.id,
                        chat_id=feed["dest_chat"],
                        reply_to=None,
                        source={"type": "http", "url": unwrap_redirect(link)},
                    )
                    asyncio.create_task(task.run())
                    log_rss.info("RSS: queued %s", link)
                except Exception as exc:  # noqa: BLE001
                    log_rss.warning("RSS queue failure: %s", exc)
            await self.bot.db.rss_mark(guid)

    def _is_direct_or_supported(self, link: str) -> bool:
        if KNOWN_VIDEO_HOST_RE.search(link):
            return True
        low = link.lower()
        return any(low.endswith(ext) for ext in (
            ".mp4", ".mkv", ".webm", ".mp3", ".m4a", ".flac",
            ".pdf", ".zip", ".rar", ".7z", ".tar", ".gz",
            ".m3u8", ".mpd", ".apk", ".docx", ".xlsx", ".iso",
        ))


# =====================================================================
# ============================ JDOWNLOADER ============================
# =====================================================================
# From handlers/jd.py — JDownloader integration via myjdapi.
# Public API: JDPipeline, leech_with_jd.


class JDPipeline:
    """Assisted JDownloader integration via myjdapi.

    Flow: /jdleech <link> -> add link -> poll -> download finished files
    locally -> hand back to the normal upload pipeline.
    """

    def __init__(self, bot) -> None:
        self.bot = bot
        self._api = None

    async def connect(self):
        if not (Config.JD_EMAIL and Config.JD_PASS and Config.JD_DEVICE):
            raise RuntimeError("JD_EMAIL / JD_PASS / JD_DEVICE not configured.")
        from myjdapi import MyJdApi  # lazy import
        api = MyJdApi()
        await asyncio.to_thread(api.connect, Config.JD_EMAIL, Config.JD_PASS)
        device = await asyncio.to_thread(api.get_device, Config.JD_DEVICE)
        self._api = device
        return self._api

    async def leech(self, link: str, chat_id: int, task) -> list[Path]:
        api = self._api or await self.connect()
        package = await asyncio.to_thread(
            api.linkgrabber.add_links,
            [{"autostart": True, "links": link, "packageName": "UploadV3"}],
        )
        log_jd.info("JD accepted: %s -> %s", link, package)
        completed: list[Path] = []
        deadline = asyncio.get_event_loop().time() + 3600
        while asyncio.get_event_loop().time() < deadline:
            if task.is_cancelled():
                raise RuntimeError("cancelled")
            await asyncio.sleep(5)
            status = await asyncio.to_thread(
                api.downloads.query_packages,
                [{"finished": True, "running": False}],
            )
            for pkg in status or []:
                for lf in pkg.get("links") or []:
                    name = lf.get("name") or ""
                    if not name:
                        continue
                    tmp = Path(tempfile.mkdtemp(prefix="jd_")) / name
                    try:
                        await asyncio.to_thread(
                            api.downloads.download,
                            [{"url": lf.get("url", "")}],
                            str(tmp.parent),
                        )
                    except Exception as exc:  # noqa: BLE001
                        log_jd.warning(
                            "JD local download failed for %s: %s", name, exc)
                        continue
                    for candidate in tmp.parent.iterdir():
                        if candidate.is_file():
                            completed.append(candidate)
            if completed:
                break
        if not completed:
            raise RuntimeError("JD gave up or finished with no files (3600s).")
        return completed


async def leech_with_jd(bot, link: str, chat_id: int, task) -> None:
    pipe = JDPipeline(bot)
    files = await pipe.leech(link, chat_id, task)
    for f in files:
        await bot.send_document(
            chat_id, str(f),
            caption=f"Finished: {f.name} ({humanize_bytes(f.stat().st_size)})",
        )
        f.unlink(missing_ok=True)


# =====================================================================
# ============================== HYPER DL =============================
# =====================================================================
# From handlers/helper_dl.py — parallel ranged reads through helper bots.
# Public API: HyperDLError, hyper_download, CHUNK.


CHUNK = 512 * 1024  # 512 KiB per GetFile call


class HyperDLError(Exception):
    pass


def _locator_from_message(message):
    """Build a raw file locator + media type from a Pyrogram Message."""
    obj = None
    media_type = None
    for attr in ("document", "video", "audio", "voice", "animation"):
        candidate = getattr(message, attr, None)
        if candidate is not None:
            obj = candidate
            media_type = "doc"
            break
    if obj is None and getattr(message, "photo", None) is not None:
        obj = message.photo
        media_type = "photo"
    if obj is None:
        return None, None
    fid = FileId.decode(obj.file_id)
    if media_type == "doc":
        loc = InputDocumentFileLocation(
            id=fid.media_id, access_hash=fid.access_hash,
            file_reference=fid.file_reference, thumb_size="",
        )
    else:
        loc = InputPhotoFileLocation(
            id=fid.media_id, access_hash=fid.access_hash,
            file_reference=fid.file_reference, thumb_size="y",
        )
    return loc, fid


async def _read_chunk(helper: Client, loc, offset: int, limit: int) -> bytes:
    res = await helper.invoke(
        GetFile(location=loc, offset=offset, limit=limit, precise=True),
    )
    return res.bytes


async def hyper_download(bot, message, dest: Path, total: int,
                         progress=None, cancel=None) -> Path:
    """Hyper Download: parallel ranged reads through helper bots.

    Each helper must be an admin in Config.LEECH_DUMP_CHAT. Falls back to
    a normal single-bot download if no helpers or any part fails.
    """
    helpers = getattr(bot, "helpers", [])
    if not helpers or not Config.LEECH_DUMP_CHAT:
        raise HyperDLError("No helpers configured")
    loc, _fid = _locator_from_message(message)
    if loc is None:
        raise HyperDLError("Message has no downloadable media")

    n_parts = min(max(4, Config.HELPER_CONCURRENCY), 64)
    bounds = [(i * total) // n_parts for i in range(n_parts + 1)]

    dest.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(dest, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
    try:
        try:
            os.posix_fallocate(fd, 0, total)
        except OSError:
            os.ftruncate(fd, total)
    finally:
        os.close(fd)

    written = 0
    lock = asyncio.Lock()
    helper_load: dict[int, int] = {id(h): 0 for h in helpers}
    _t0 = time.monotonic()

    def pick_helper() -> Client:
        return min(helpers, key=lambda h: helper_load[id(h)])

    async def one(part_idx: int) -> bool:
        nonlocal written
        start, end = bounds[part_idx], bounds[part_idx + 1]
        pos = start
        while pos < end:
            if cancel and cancel():
                raise HyperDLError("cancelled")
            limit = min(CHUNK, end - pos)
            helper = pick_helper()
            try:
                block = await _read_chunk(helper, loc, pos, limit)
            except Exception as exc:  # noqa: BLE001
                log_hyper.warning(
                    "Helper %s failed at %s+%s: %s", id(helper), pos, limit, exc,
                )
                helper_load[id(helper)] = 1 << 60
                if all(v >= (1 << 60) for v in helper_load.values()):
                    raise HyperDLError("All helpers failed") from exc
                continue
            fd_ = os.open(dest, os.O_RDWR)
            try:
                await asyncio.get_running_loop().run_in_executor(
                    None, os.pwrite, fd_, block, pos,
                )
            finally:
                os.close(fd_)
            pos += len(block)
            helper_load[id(helper)] += len(block)
            async with lock:
                written += len(block)
                if progress:
                    progress(written, total)
        return True

    try:
        results = await asyncio.gather(
            *[one(i) for i in range(n_parts)],
            return_exceptions=True,
        )
        if any(isinstance(r, Exception) for r in results):
            raise HyperDLError("One or more parts failed")
    except Exception:
        log_hyper.exception("Hyper-DL failed, falling back to normal download")
        if dest.exists():
            dest.unlink(missing_ok=True)
        raise

    elapsed = max(0.001, time.monotonic() - _t0)
    log_hyper.info(
        "Hyper-DL complete: %s in %.1fs (%.2f MiB/s) via %d helpers",
        dest.name, elapsed, (total / 1024 / 1024) / elapsed, len(helpers),
    )
    return dest


# =====================================================================
# ============================== EXPORTS ==============================
# =====================================================================

__all__ = [
    # TASKS
    "persist_task",
    "drop_task",
    "resume_interrupted",
    "_requeue",
    # RSS ENGINE
    "RSSRunner",
    # JDOWNLOADER
    "JDPipeline",
    "leech_with_jd",
    # HYPER DL
    "HyperDLError",
    "hyper_download",
    "CHUNK",
]
