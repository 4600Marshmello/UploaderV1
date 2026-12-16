# UploadV3/handlers/upload.py
"""Upload engine (no commands): TaskManager + Task.

- Uploads from disk only (Pyrogram streams the file; nothing loaded in RAM).
- Progress from Pyrogram's real callback; status edited every PROGRESS_INTERVAL.
- Default mode is video (supports_streaming, real ffprobe metadata, ffmpeg thumb).
- Images as documents by default (usettings can send as photo).
- Bot sends up to BOT_LIMIT (2 GB). With a premium USER_SESSION:
  user client uploads to DUMP_CHANNEL, bot copy_message to the requester.
- Over-limit: videos split with ffmpeg -c copy; other files split as raw bytes.
- Every task has an id, live status with Cancel button, and is cancellable in
  every stage. Files are always deleted in a finally block.

Cancellation note
------------------
`client.stop_transmission()` triggers a Pyrogram internal exception whose
import path differs between Pyrogram forks. We do NOT import it; the progress
callbacks raise our own `TaskCancelled`, and any other exception is inspected
against `self.is_cancelled()` in the surrounding handler. This keeps the
behaviour correct on kurigram and stock Pyrogram.
"""
from __future__ import annotations

import asyncio
import contextlib
import html
import json
import logging
import re
import shutil
import time
import uuid
from collections import deque
from pathlib import Path

from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from core.config import Config
from handlers.archive import ArchiveError, create_zip, extract, is_archive
from handlers.download import (
    CancelledTransfer,
    DownloadError,
    assert_public_url,
    check_disk_space,
    download_http,
    download_ytdlp,
    humanize_bytes,
    humanize_seconds,
    safe_filename,
)

log = logging.getLogger("uploadv3.upload")

BOT_LIMIT = 2000 * 1024 * 1024          # max per-file for the bot session
USER_LIMIT = 4 * 1024 ** 3              # max per-file for a premium user session
MAX_EXTRACTED_FILES = 100
SAMPLE_WINDOW = 3.0

VIDEO_EXT = {".mp4", ".mkv", ".webm", ".mov", ".avi", ".m4v", ".ts", ".flv", ".wmv", ".mpg", ".mpeg"}
AUDIO_EXT = {".mp3", ".m4a", ".aac", ".flac", ".wav", ".ogg", ".opus", ".wma"}
IMAGE_EXT = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".gif", ".tiff"}


class TaskError(Exception):
    pass


class TaskCancelled(Exception):
    pass


# --------------------------------------------------------------------- utils
def tg_file_name(message) -> str:
    for attr in ("document", "video", "audio", "voice", "animation"):
        obj = getattr(message, attr, None)
        if obj is not None and getattr(obj, "file_name", None):
            return obj.file_name
    if getattr(message, "photo", None):
        return f"photo_{message.id}.jpg"
    if getattr(message, "video", None):
        return f"video_{message.id}.mp4"
    if getattr(message, "audio", None):
        return f"audio_{message.id}.mp3"
    return f"file_{message.id}"


async def _run_ffmpeg(cmd: list[str], cancel_check=None) -> int:
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL
    )
    while proc.returncode is None:
        if cancel_check and cancel_check():
            with contextlib.suppress(ProcessLookupError):
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 5)
            except asyncio.TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
            return -1
        await asyncio.sleep(0.3)
    return proc.returncode


async def probe_media(path: Path) -> dict:
    meta = {
        "has_video": False, "has_audio": False, "duration": 0.0,
        "width": 0, "height": 0, "title": None, "artist": None,
    }
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-print_format", "json",
            "-show_format", "-show_streams", str(path),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await proc.communicate()
        if proc.returncode != 0:
            return meta
        data = json.loads(out.decode("utf-8", "ignore") or "{}")
    except Exception:  # noqa: BLE001
        return meta
    fmt = data.get("format") or {}
    try:
        meta["duration"] = float(fmt.get("duration") or 0)
    except (TypeError, ValueError):
        meta["duration"] = 0.0
    tags = {str(k).lower(): v for k, v in (fmt.get("tags") or {}).items()}
    meta["title"] = tags.get("title") or None
    meta["artist"] = tags.get("artist") or None
    for stream in data.get("streams") or []:
        ctype = stream.get("codec_type")
        if ctype == "video":
            if (stream.get("disposition") or {}).get("attached_pic"):
                continue
            meta["has_video"] = True
            meta["width"] = int(stream.get("width") or 0)
            meta["height"] = int(stream.get("height") or 0)
            if not meta["duration"]:
                with contextlib.suppress(TypeError, ValueError):
                    meta["duration"] = float(stream.get("duration") or 0)
        elif ctype == "audio":
            meta["has_audio"] = True
            if not meta["duration"]:
                with contextlib.suppress(TypeError, ValueError):
                    meta["duration"] = float(stream.get("duration") or 0)
    return meta


def resolve_kind(path: Path, meta: dict, settings: dict) -> str:
    ext = path.suffix.lower()
    if ext in VIDEO_EXT and meta.get("has_video") and meta.get("duration", 0) > 0:
        return "video"
    if ext in AUDIO_EXT and meta.get("has_audio") and not meta.get("has_video"):
        return "audio"
    if ext in IMAGE_EXT:
        return "photo" if settings.get("send_as_photo") else "document"
    return "document"


async def make_video_thumb(path: Path, workdir: Path) -> Path | None:
    out = workdir / f"{path.stem}.thumb.jpg"
    for ss in ("1", "0"):
        await _run_ffmpeg([
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-ss", ss, "-i", str(path), "-frames:v", "1",
            "-vf", "scale=320:-2", "-q:v", "4", str(out),
        ])
        if out.exists() and out.stat().st_size > 0:
            return out
    return None


async def extract_audio_cover(path: Path, workdir: Path) -> Path | None:
    out = workdir / f"{path.stem}.cover.jpg"
    await _run_ffmpeg([
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-i", str(path), "-map", "0:v:0?", "-frames:v", "1",
        "-vf", "scale=320:-2", "-q:v", "4", str(out),
    ])
    if out.exists() and out.stat().st_size > 0:
        return out
    return None


def _task_keyboard(task_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✖️ Cancel", callback_data=f"cancel#{task_id}")],
        [InlineKeyboardButton("🔄 Status", callback_data=f"status#{task_id}")],
    ])


STAGE_LABEL = {
    "queued": "⏳ Queued",
    "starting": "🚀 Starting",
    "downloading": "⬇️ Downloading",
    "analyzing": "🔍 Analyzing",
    "compressing": "🗜 Compressing",
    "extracting": "📦 Extracting",
    "splitting": "✂️ Splitting",
    "uploading": "⬆️ Uploading",
    "delivering": "📤 Delivering",
    "done": "✅ Done",
    "failed": "❌ Failed",
    "cancelled": "🚫 Cancelled",
}


# -------------------------------------------------------------------- manager
class TaskManager:
    def __init__(self, bot) -> None:
        self.bot = bot
        self._tasks: dict[str, "Task"] = {}
        self._user_tasks: dict[int, set[str]] = {}
        self._sems: dict[int, asyncio.Semaphore] = {}
        self._locks: dict[int, asyncio.Lock] = {}

    def new_id(self) -> str:
        return uuid.uuid4().hex[:10]

    def semaphore(self, user_id: int) -> asyncio.Semaphore:
        if user_id not in self._sems:
            self._sems[user_id] = asyncio.Semaphore(max(1, Config.MAX_TASKS_PER_USER))
        return self._sems[user_id]

    def transfer_lock(self, client) -> asyncio.Lock:
        key = id(client)
        if key not in self._locks:
            self._locks[key] = asyncio.Lock()
        return self._locks[key]

    async def create(self, user_id: int, chat_id: int, reply_to: int | None,
                     source: dict, *, output_name: str | None = None,
                     archive: bool = False, password: str | None = None,
                     zip_mode: bool = False) -> "Task":
        tid = self.new_id()
        text = f"⏳ <b>Queued</b>\nTask: <code>{tid}</code>\nWaiting for a free slot…"
        status = await self._send_status(chat_id, text, reply_to, _task_keyboard(tid))
        task = Task(self, tid, user_id, chat_id, status, source,
                    output_name=output_name, archive=archive,
                    password=password, zip_mode=zip_mode)
        self._tasks[tid] = task
        self._user_tasks.setdefault(user_id, set()).add(tid)
        return task

    async def _send_status(self, chat_id, text, reply_to, markup):
        for _ in range(3):
            try:
                return await self.bot.send_message(
                    chat_id, text, reply_to_message_id=reply_to,
                    reply_markup=markup, disable_web_page_preview=True,
                )
            except FloodWait as fw:
                await asyncio.sleep(int(fw.value) + 1)
        return await self.bot.send_message(chat_id, text, reply_markup=markup)

    def get(self, task_id: str) -> "Task | None":
        return self._tasks.get(task_id)

    def remove(self, task_id: str) -> None:
        task = self._tasks.pop(task_id, None)
        if task is not None:
            bucket = self._user_tasks.get(task.user_id)
            if bucket is not None:
                bucket.discard(task_id)
                if not bucket:
                    self._user_tasks.pop(task.user_id, None)

    def active_for(self, user_id: int) -> list["Task"]:
        return [self._tasks[tid] for tid in self._user_tasks.get(user_id, set())
                if tid in self._tasks]

    def all_active(self) -> list["Task"]:
        return list(self._tasks.values())


# ----------------------------------------------------------------------- task
class Task:
    def __init__(self, manager: TaskManager, task_id: str, user_id: int,
                 chat_id: int, status_message, source: dict, *,
                 output_name: str | None, archive: bool,
                 password: str | None, zip_mode: bool) -> None:
        self.manager = manager
        self.bot = manager.bot
        self.id = task_id
        self.user_id = user_id
        self.chat_id = chat_id
        self.status_message = status_message
        self.source = source
        self.output_name = output_name
        self.archive_mode = archive
        self.password = password
        self.zip_mode = zip_mode

        self.stage = "queued"
        self.name = "…"
        self.started = time.monotonic()
        self.cancel_event = asyncio.Event()

        self.done = 0
        self.total = 0
        self._phase: str | None = None
        self._samples: deque[tuple[float, int]] = deque()
        self._speed = 0.0

        self.download_bytes = 0
        self.download_started: float | None = None
        self.download_ended: float | None = None
        self.upload_bytes = 0
        self.upload_started: float | None = None
        self.upload_ended: float | None = None
        self.parts_sent = 0
        self.parts_total = 1
        self.sent_ids: list[tuple[int, int]] = []
        self.archive_summary: tuple[int, int, list[str]] | None = None

        self.files: list[Path] = []
        self.dirs: list[Path] = []
        self.user_settings: dict = {}
        self._active_client = None
        self._status_task: asyncio.Task | None = None
        self._edit_lock = asyncio.Lock()
        self.error: str | None = None

    # ------------------------------------------------------------ primitives
    def is_cancelled(self) -> bool:
        return self.cancel_event.is_set()

    def cancel(self) -> None:
        self.cancel_event.set()
        client = self._active_client
        if client is not None:
            with contextlib.suppress(Exception):
                client.stop_transmission()

    def set_stage(self, stage: str) -> None:
        if self.stage == stage:
            return
        self.stage = stage
        self._samples.clear()
        self._speed = 0.0
        self._phase = None
        self.done = 0
        self.total = 0

    def on_progress(self, phase: str, current: int, total: int) -> None:
        now = time.monotonic()
        if self._phase != phase:
            self._phase = phase
            self._samples.clear()
            self._speed = 0.0
        self.done = max(0, int(current))
        self.total = max(0, int(total or 0))
        if phase == "download":
            self.download_bytes = max(self.download_bytes, self.done)
        elif phase == "upload":
            self.upload_bytes = max(self.upload_bytes, self.done)
        self._samples.append((now, self.done))
        while len(self._samples) > 1 and now - self._samples[0][0] > SAMPLE_WINDOW:
            self._samples.popleft()
        if len(self._samples) >= 2:
            dt = self._samples[-1][0] - self._samples[0][0]
            db = self._samples[-1][1] - self._samples[0][1]
            self._speed = (db / dt) if (dt >= 0.5 and db > 0) else 0.0

    def _elapsed(self) -> float:
        return time.monotonic() - self.started

    def _eta(self) -> int | None:
        if self._speed > 1 and self.total and self.done < self.total:
            return int((self.total - self.done) / self._speed)
        return None

    # ---------------------------------------------------------------- status
    def status_text(self) -> str:
        lines = [f"<b>{STAGE_LABEL.get(self.stage, self.stage)}</b>"]
        lines.append(f"File: <code>{html.escape(self.name or '…')[:80]}</code>")
        if self.stage in ("downloading", "uploading", "splitting") and self.total:
            pct = self.done * 100 / self.total
            lines.append(f"{humanize_bytes(self.done)} / {humanize_bytes(self.total)} ({pct:.1f}%)")
            if self._speed > 1:
                lines.append(f"Speed: {humanize_bytes(self._speed)}/s")
                eta = self._eta()
                if eta is not None:
                    lines.append(f"ETA: {humanize_seconds(eta)}")
        elif self.stage == "extracting":
            lines.append("Extracting archive…")
        elif self.stage == "delivering":
            lines.append("Copying the uploaded file to your chat…")
        lines.append(f"Elapsed: {humanize_seconds(self._elapsed())}")
        return "\n".join(lines)

    def status_line(self) -> str:
        parts = [f"• <code>{self.id}</code> — <b>{STAGE_LABEL.get(self.stage, self.stage)}</b>"]
        parts.append(f"<code>{html.escape(self.name or '…')[:40]}</code>")
        if self.total:
            pct = self.done * 100 / self.total
            parts.append(f"{humanize_bytes(self.done)}/{humanize_bytes(self.total)} ({pct:.0f}%)")
        if self._speed > 1:
            parts.append(f"{humanize_bytes(self._speed)}/s")
        eta = self._eta()
        if eta is not None:
            parts.append(f"ETA {humanize_seconds(eta)}")
        parts.append(f"{humanize_seconds(self._elapsed())}")
        return " | ".join(parts)

    def snapshot(self) -> str:
        return f"<b>Task</b> <code>{self.id}</code>\n{self.status_text()}"

    async def _edit_status(self, text: str, markup=None) -> None:
        async with self._edit_lock:
            for _ in range(2):
                try:
                    await self.status_message.edit_text(
                        text, reply_markup=markup, disable_web_page_preview=True
                    )
                    return
                except MessageNotModified:
                    return
                except FloodWait as fw:
                    await asyncio.sleep(int(fw.value) + 1)
                except Exception:  # noqa: BLE001
                    return

    async def _status_loop(self) -> None:
        while True:
            await asyncio.sleep(max(1, Config.PROGRESS_INTERVAL))
            if self.stage in ("done", "failed", "cancelled"):
                return
            await self._edit_status(self.status_text(), _task_keyboard(self.id))

    # --------------------------------------------------------------- running
    async def run(self) -> None:
        sem = self.manager.semaphore(self.user_id)
        await sem.acquire()
        try:
            await self._run_inner()
        except asyncio.CancelledError:
            self._cleanup_files()
            raise
        finally:
            sem.release()
            self.manager.remove(self.id)

    async def _run_inner(self) -> None:
        self.set_stage("starting")
        self._status_task = asyncio.create_task(self._status_loop())
        cancelled = False
        try:
            await self._pipeline()
            self.set_stage("done")
        except (TaskCancelled, CancelledTransfer):
            cancelled = True
            self.set_stage("cancelled")
        except Exception as exc:  # noqa: BLE001
            # Any Pyrogram fork exception from stop_transmission() lands here;
            # if the cancel flag is set we treat it as a cancel, never as a
            # fake success.
            if self.is_cancelled():
                cancelled = True
                self.set_stage("cancelled")
            else:
                self.error = str(exc) or exc.__class__.__name__
                log.exception("task %s failed: %s", self.id, self.error)
                self.set_stage("failed")
        finally:
            if self._status_task is not None:
                self._status_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._status_task
                self._status_task = None

        self._cleanup_files()

        if self.stage == "done":
            text = self._success_text()
        elif cancelled or self.stage == "cancelled":
            text = self._cancel_text()
        else:
            text = self._fail_text()
        await self._edit_status(text, None)

    # -------------------------------------------------------------- pipeline
    async def _pipeline(self) -> None:
        if self.is_cancelled():
            raise TaskCancelled
        self.user_settings = await self.bot.db.get_user_settings(self.user_id)

        workdir = Path(Config.DOWNLOAD_DIR) / f"task_{self.id}"
        workdir.mkdir(parents=True, exist_ok=True)
        self.dirs.append(workdir)

        path = await self._obtain_source(workdir)
        self.files.append(path)
        if self.output_name:
            path = self._maybe_rename(path, workdir)

        self.set_stage("analyzing")
        meta = await probe_media(path)

        if self.zip_mode:
            self.set_stage("compressing")
            zip_path = workdir / (Path(self.output_name or path.name).stem + ".zip")
            await create_zip([path], zip_path, cancel_check=self.is_cancelled)
            self.files.append(zip_path)
            path = zip_path
            meta = {"has_video": False, "has_audio": False, "duration": 0.0,
                    "width": 0, "height": 0, "title": None, "artist": None}

        bot_settings = await self.bot.db.get_bot_settings()
        auto_unzip = bool(bot_settings.get("auto_unzip"))
        if not self.zip_mode and (self.archive_mode or (auto_unzip and is_archive(path.name))):
            await self._archive_flow(path, workdir)
            return

        await self._deliver(path, meta, workdir)

    async def _obtain_source(self, workdir: Path) -> Path:
        src = self.source
        if src["type"] == "telegram":
            message = src["message"]
            name = self.output_name or tg_file_name(message)
            dest = workdir / safe_filename(name)
            self.name = dest.name
            hint = 0
            for attr in ("document", "video", "audio", "animation"):
                obj = getattr(message, attr, None)
                if obj is not None and getattr(obj, "file_size", None):
                    hint = int(obj.file_size)
                    break
            check_disk_space(workdir, hint or 512 * 1024 * 1024)
            self.set_stage("downloading")
            self.download_started = time.monotonic()
            try:
                got = await message.download(
                    file_name=str(dest), progress=self._download_progress()
                )
            except asyncio.CancelledError:
                raise
            except TaskCancelled:
                raise
            except Exception as exc:  # noqa: BLE001
                if self.is_cancelled():
                    raise TaskCancelled from exc
                raise TaskError(f"Telegram download failed: {exc}") from exc
            self.download_ended = time.monotonic()
            path = Path(got or dest)
            if not path.exists() or path.stat().st_size == 0:
                raise TaskError("Telegram download produced no file.")
            self.download_bytes = path.stat().st_size
            await self.bot.db.increment_stats("downloads")
            await self.bot.db.increment_stats("download_bytes", self.download_bytes)
            return path

        url = src["url"]
        await assert_public_url(url)
        self.set_stage("downloading")
        self.download_started = time.monotonic()
        try:
            if src["type"] == "ytdlp":
                path = await download_ytdlp(self, url, workdir)
            else:
                path = await download_http(self, url, workdir)
        except CancelledTransfer as exc:
            raise TaskCancelled from exc
        except DownloadError as exc:
            raise TaskError(str(exc)) from exc
        self.download_ended = time.monotonic()
        self.download_bytes = path.stat().st_size
        await self.bot.db.increment_stats("downloads")
        await self.bot.db.increment_stats("download_bytes", self.download_bytes)
        return path

    def _download_progress(self):
        def cb(current: int, total: int) -> None:
            if self.is_cancelled():
                raise TaskCancelled()
            self.on_progress("download", current, total)
        return cb

    def _maybe_rename(self, path: Path, workdir: Path) -> Path:
        target = workdir / safe_filename(self.output_name)
        if path.resolve() == target.resolve():
            return path
        try:
            path.replace(target)
            return target
        except Exception:  # noqa: BLE001
            return path

    # ---------------------------------------------------------------- deliver
    async def _deliver(self, path: Path, meta: dict, workdir: Path,
                       *, archive_item: bool = False) -> None:
        kind = resolve_kind(path, meta, self.user_settings)
        size = path.stat().st_size
        self.name = path.name

        direct_limit = BOT_LIMIT if not self.bot.user_premium else min(
            self.bot.max_file_size, USER_LIMIT
        )
        per_part = max(1024 * 1024, min(Config.SPLIT_SIZE, direct_limit))

        if size <= direct_limit:
            await self._send_sequence([path], [meta], kind, workdir, raw_split=False)
            return

        self.set_stage("splitting")
        if kind == "video" and meta.get("has_video") and meta.get("duration", 0) > 0:
            parts = await self._split_video(path, meta, per_part, workdir)
            self.files.extend(parts)
            metas = [await probe_media(part) for part in parts]
            await self._send_sequence(parts, metas, "video", workdir, raw_split=False)
        else:
            parts = await self._split_raw(path, per_part, workdir)
            self.files.extend(parts)
            metas = [None] * len(parts)
            await self._send_sequence(parts, metas, "document", workdir, raw_split=True)

    async def _archive_flow(self, path: Path, workdir: Path) -> None:
        self.set_stage("extracting")
        out_dir = workdir / "extracted"
        try:
            items = await extract(path, out_dir, self.password,
                                  cancel_check=self.is_cancelled)
        except ArchiveError as exc:
            if self.is_cancelled():
                raise TaskCancelled from exc
            raise TaskError(str(exc)) from exc
        if not items:
            raise TaskError("Archive contains no files.")
        if len(items) > MAX_EXTRACTED_FILES:
            items = items[:MAX_EXTRACTED_FILES]
        self.files.extend(items)

        sent = 0
        failed = 0
        errors: list[str] = []
        for item in items:
            if self.is_cancelled():
                raise TaskCancelled
            try:
                meta = await probe_media(item)
                await self._deliver(item, meta, workdir, archive_item=True)
                sent += 1
            except TaskCancelled:
                raise
            except Exception as exc:  # noqa: BLE001
                if self.is_cancelled():
                    raise TaskCancelled from exc
                failed += 1
                errors.append(f"{item.name}: {exc}")
                log.warning("archive item failed (%s): %s", item.name, exc)
        self.archive_summary = (sent, failed, errors)
        self.set_stage("done")

    # ----------------------------------------------------------------- splits
    async def _split_video(self, src: Path, meta: dict, part_limit: int,
                           workdir: Path) -> list[Path]:
        size = src.stat().st_size
        duration = float(meta.get("duration") or 0)
        if duration <= 0:
            raise TaskError("Cannot split this video: unknown duration.")
        seg = max(2.0, duration * (part_limit / size) * 0.90)
        pattern = workdir / f"{src.stem}.part%03d{src.suffix}"
        cmd = [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-i", str(src), "-map", "0", "-c", "copy",
            "-f", "segment", "-segment_time", f"{seg:.3f}",
            "-reset_timestamps", "1", str(pattern),
        ]
        rc = await _run_ffmpeg(cmd, cancel_check=self.is_cancelled)
        if rc == -1 or self.is_cancelled():
            raise TaskCancelled
        if rc != 0:
            raise TaskError("ffmpeg failed to split the video.")
        prefix = f"{src.stem}.part"
        parts = sorted(
            p for p in workdir.iterdir()
            if p.is_file() and p.name.startswith(prefix) and p.suffix == src.suffix
        )
        if not parts:
            raise TaskError("No video parts were produced.")
        for part in parts:
            if part.stat().st_size > USER_LIMIT:
                raise TaskError(f"Part {part.name} is still over the 4 GB limit.")
        return parts

    async def _split_raw(self, src: Path, part_limit: int, workdir: Path) -> list[Path]:
        size = src.stat().st_size
        parts: list[Path] = []
        chunk = 8 * 1024 * 1024
        index = 1
        written = 0
        processed = 0
        out = None
        out_path: Path | None = None
        try:
            with open(src, "rb") as fin:
                out_path = workdir / f"{src.name}.part{index:03d}"
                out = open(out_path, "wb")
                parts.append(out_path)
                while True:
                    if self.is_cancelled():
                        raise TaskCancelled
                    block = await asyncio.to_thread(fin.read, chunk)
                    if not block:
                        break
                    pos = 0
                    while pos < len(block):
                        take = min(len(block) - pos, part_limit - written)
                        out.write(block[pos:pos + take])
                        pos += take
                        written += take
                        processed += take
                        if written >= part_limit:
                            out.close()
                            index += 1
                            out_path = workdir / f"{src.name}.part{index:03d}"
                            out = open(out_path, "wb")
                            parts.append(out_path)
                            written = 0
                    self.on_progress("splitting", processed, size)
        finally:
            if out is not None and not out.closed:
                with contextlib.suppress(Exception):
                    out.close()
        parts = [p for p in parts if p.exists() and p.stat().st_size > 0]
        if not parts:
            raise TaskError("Raw split produced no parts.")
        return parts

    # ------------------------------------------------------------------ send
    async def _send_sequence(self, paths: list[Path], metas: list[dict | None],
                             kind: str, workdir: Path, *, raw_split: bool) -> None:
        total_all = sum(p.stat().st_size for p in paths)
        self.parts_total = len(paths)
        base = 0
        if self.upload_started is None:
            self.upload_started = time.monotonic()
        for index, (path, meta) in enumerate(zip(paths, metas), start=1):
            if self.is_cancelled():
                raise TaskCancelled
            self.set_stage("uploading")
            caption = self._caption(path, index, len(paths), raw_split)
            size = path.stat().st_size
            await self._send_one(path, meta or {}, kind, caption, base, total_all)
            base += size
            self.parts_sent += 1
            await self.bot.db.increment_stats("uploads")
            await self.bot.db.increment_stats("upload_bytes", size)
        self.upload_ended = time.monotonic()

    async def _send_one(self, path: Path, meta: dict, kind: str, caption: str,
                        base: int, total_all: int) -> None:
        size = path.stat().st_size
        thumb = await self._thumb_for(path, kind)
        progress = self._upload_progress(base, total_all)

        if size <= BOT_LIMIT:
            async with self.manager.transfer_lock(self.bot):
                self._active_client = self.bot
                try:
                    sent = await self._dispatch(
                        self.bot, self.chat_id, path, kind, meta, caption, thumb, progress
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if self.is_cancelled():
                        raise TaskCancelled from exc
                    raise
                finally:
                    self._active_client = None
        else:
            if not self.bot.user_premium or self.bot.user_client is None:
                raise TaskError(
                    "File is over 2 GB and no premium USER_SESSION is configured."
                )
            if not Config.DUMP_CHANNEL:
                raise TaskError("DUMP_CHANNEL must be set for 4 GB uploads.")
            async with self.manager.transfer_lock(self.bot.user_client):
                self._active_client = self.bot.user_client
                try:
                    dumped = await self._dispatch(
                        self.bot.user_client, Config.DUMP_CHANNEL,
                        path, kind, meta, caption, thumb, progress,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if self.is_cancelled():
                        raise TaskCancelled from exc
                    raise
                finally:
                    self._active_client = None
            self.set_stage("delivering")
            async with self.manager.transfer_lock(self.bot):
                self._active_client = self.bot
                try:
                    sent = await self.bot.copy_message(
                        self.chat_id, Config.DUMP_CHANNEL, dumped.id, caption=caption
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    if self.is_cancelled():
                        raise TaskCancelled from exc
                    raise
                finally:
                    self._active_client = None

        self.sent_ids.append((sent.chat.id, sent.id))
        await self._log_sent(sent, caption)

    def _upload_progress(self, base: int, total_all: int):
        def cb(current: int, total: int) -> None:
            if self.is_cancelled():
                raise TaskCancelled()
            self.on_progress("upload", base + current, total_all)
        return cb

    async def _dispatch(self, client, chat_id, path: Path, kind: str,
                        meta: dict, caption: str, thumb, progress):
        if kind == "video":
            return await client.send_video(
                chat_id,
                video=str(path),
                caption=caption,
                duration=int(meta.get("duration") or 0),
                width=int(meta.get("width") or 0) or None,
                height=int(meta.get("height") or 0) or None,
                supports_streaming=True,
                thumb=str(thumb) if thumb else None,
                file_name=path.name,
                progress=progress,
            )
        if kind == "audio":
            return await client.send_audio(
                chat_id,
                audio=str(path),
                caption=caption,
                duration=int(meta.get("duration") or 0),
                performer=meta.get("artist") or "Unknown",
                title=meta.get("title") or path.stem,
                thumb=str(thumb) if thumb else None,
                file_name=path.name,
                progress=progress,
            )
        if kind == "photo":
            return await client.send_photo(
                chat_id,
                photo=str(path),
                caption=caption,
                progress=progress,
            )
        return await client.send_document(
            chat_id,
            document=str(path),
            caption=caption,
            thumb=str(thumb) if thumb else None,
            file_name=path.name,
            progress=progress,
        )

    async def _thumb_for(self, path: Path, kind: str) -> Path | None:
        custom = self.user_settings.get("thumbnail")
        if custom:
            custom_path = Path(str(custom))
            if custom_path.exists() and custom_path.is_file():
                return custom_path
        if kind == "video":
            return await make_video_thumb(path, path.parent)
        if kind == "audio":
            return await extract_audio_cover(path, path.parent)
        return None

    def _caption(self, path: Path, index: int, count: int, raw_split: bool) -> str:
        size = path.stat().st_size
        parts_note = f"\nPart {index}/{count}" if count > 1 else ""
        join_hint = ""
        if raw_split and count > 1:
            base_name = path.name.split(".part")[0]
            join_hint = (
                f"\nJoin all parts with: <code>cat {base_name}.part* > "
                f"{base_name}</code>"
            )
        head = f"{html.escape(path.name)}\n{humanize_bytes(size)}{parts_note}{join_hint}"
        base = self.user_settings.get("caption") or ""
        if base:
            try:
                rendered = str(base).format(name=path.name, size=humanize_bytes(size))
            except (KeyError, IndexError, ValueError):
                rendered = str(base)
            return f"{html.escape(rendered)}\n\n{head}"
        return head

    async def _log_sent(self, message, caption: str) -> None:
        if not Config.LOG_CHANNEL:
            return
        try:
            await self.bot.copy_message(
                Config.LOG_CHANNEL, message.chat.id, message.id, caption=caption
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("LOG_CHANNEL copy failed: %s", exc)

    def _success_text(self) -> str:
        elapsed = self._elapsed()
        dl_avg = 0.0
        if self.download_started and self.download_ended and self.download_ended > self.download_started:
            dl_avg = self.download_bytes / (self.download_ended - self.download_started)
        ul_avg = 0.0
        if self.upload_started and self.upload_ended and self.upload_ended > self.upload_started:
            ul_avg = self.upload_bytes / (self.upload_ended - self.upload_started)

        lines = [
            "✅ <b>Done</b>",
            f"File: <code>{html.escape(self.name or '…')[:80]}</code>",
            f"Size: {humanize_bytes(self.download_bytes or self.upload_bytes)}",
            f"Parts: {self.parts_sent}/{self.parts_total}",
            f"Time: {humanize_seconds(elapsed)}",
        ]
        if dl_avg > 0:
            lines.append(f"Avg download: {humanize_bytes(dl_avg)}/s")
        if ul_avg > 0:
            lines.append(f"Avg upload: {humanize_bytes(ul_avg)}/s")
        if self.archive_summary:
            sent, failed, _errors = self.archive_summary
            lines.append(f"Archive: {sent} sent, {failed} failed")
        return "\n".join(lines)

    def _fail_text(self) -> str:
        reason = (self.error or "unknown error").strip()[:400]
        return (
            "❌ <b>Failed</b>\n"
            f"File: <code>{html.escape(self.name or '…')[:80]}</code>\n"
            f"Reason: <code>{html.escape(reason)}</code>"
        )

    def _cancel_text(self) -> str:
        return (
            "🚫 <b>Cancelled</b>\n"
            f"File: <code>{html.escape(self.name or '…')[:80]}</code>"
        )

    def _cleanup_files(self) -> None:
        for f in list(self.files):
            with contextlib.suppress(Exception):
                fp = Path(f)
                if fp.exists():
                    fp.unlink()
        for d in list(self.dirs):
            with contextlib.suppress(Exception):
                dp = Path(d)
                if dp.exists():
                    shutil.rmtree(dp, ignore_errors=True)
        self.files.clear()
        self.dirs.clear()


__all__ = [
    "TaskManager",
    "Task",
    "TaskError",
    "TaskCancelled",
    "BOT_LIMIT",
    "USER_LIMIT",
    "probe_media",
    "resolve_kind",
    "tg_file_name",
]
