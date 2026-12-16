# UploadV3/handlers/download.py
"""Download pipeline v2 (with v1 backwards-compat shims).

Flow:
  * URL → normalise → handlers.resolver.fetch → seg downloader or yt-dlp.
  * Segmented downloader: N parallel Range chunks, resume via .progress file,
    positional writes on a preallocated file, sanity checks on completion.
  * Sanity: minimum size, content-type vs expectation, size vs Content-Length.

Legacy shims at the end of this file expose the v1 API surface
(`is_url`, `download_http`, `download_ytdlp`, `detect_kind`) so older modules
(`handlers/upload.py`, `plugins/start.py`) keep working unchanged while the
pipeline is migrated piece by piece.
"""
from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import re
import shutil
import socket
import time
import uuid
from pathlib import Path
from typing import Any, Callable
from urllib.parse import unquote, urlparse

import aiohttp

from core.config import Config

log = logging.getLogger("uploadv3.download")


# ==================================================================== errors
class DownloadError(Exception):
    pass


class NotSupported(DownloadError):
    pass


class CaptchaRequired(DownloadError):
    pass


class CancelledTransfer(Exception):
    pass


# ================================================================ helpers
def humanize_bytes(num: float) -> str:
    try:
        num = float(num)
    except (TypeError, ValueError):
        return "0 B"
    if num < 1024:
        return f"{int(num)} B"
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        num /= 1024.0
        if num < 1024 or unit == "TiB":
            return f"{num:.2f} {unit}"
    return f"{num:.2f} TiB"


def humanize_seconds(sec: float) -> str:
    try:
        sec = int(sec)
    except (TypeError, ValueError):
        return "--"
    if sec < 0:
        return "--"
    if sec < 60:
        return f"{sec}s"
    m, s = divmod(sec, 60)
    h, m = divmod(m, 60)
    return f"{h}h {m:02d}m {s:02d}s" if h else f"{m}m {s:02d}s"


def safe_filename(name: str) -> str:
    name = (name or "").strip().replace("\\", "_").replace("/", "_")
    name = re.sub(r'[\x00-\x1f<>:"|?*]', "_", name).strip(". ") or "file"
    if len(name) > 180:
        stem, dot, ext = name.rpartition(".")
        if dot and len(ext) <= 10:
            name = stem[: 180 - len(ext) - 1] + "." + ext
        else:
            name = name[:180]
    return name


_HTML_CT = ("text/html", "application/xhtml", "text/plain")


async def assert_public_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        raise DownloadError("Only http(s) URLs are supported.")
    host = (parsed.hostname or "").lower()
    if not host:
        raise DownloadError("URL has no hostname.")
    if host in ("localhost", "localhost.localdomain") or host.endswith(".localhost"):
        raise DownloadError("Blocked: localhost is not allowed.")
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, None)
    except socket.gaierror as exc:
        raise DownloadError(f"Cannot resolve {host}: {exc}") from exc
    for info in infos:
        addr = info[4][0]
        try:
            ip = ipaddress.ip_address(addr.split("%")[0])
        except ValueError:
            continue
        if (ip.is_private or ip.is_loopback or ip.is_link_local
                or ip.is_reserved or ip.is_multicast or ip.is_unspecified):
            raise DownloadError("Blocked: link resolves to a private address.")


def check_disk_space(dest: Path, needed: int) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    usage = shutil.disk_usage(dest)
    need = int(needed) * 1.2 + 100 * 1024 * 1024
    if usage.free < need:
        raise DownloadError(
            f"Not enough disk space: need ~{humanize_bytes(need)}, "
            f"free {humanize_bytes(usage.free)}."
        )


def sniff_extension(head: bytes) -> str | None:
    """Tiny magic-byte sniff. Only the signatures we actually care about."""
    if not head:
        return None
    sigs = [
        (b"%PDF-", ".pdf"),
        (b"PK\x03\x04", ".zip"),
        (b"Rar!\x1a\x07", ".rar"),
        (b"7z\xbc\xaf\x27\x1c", ".7z"),
        (b"\x1f\x8b", ".gz"),
        (b"ID3", ".mp3"),
        (b"RIFF", ".wav"),
        (b"OggS", ".ogg"),
        (b"\x00\x00\x00\x18ftypmp4", ".mp4"),
        (b"\x00\x00\x00 ftyp", ".mp4"),
        (b"\x00\x00\x00\x18ftypM4V", ".m4v"),
        (b"\x1aE\xdf\xa3", ".webm"),
        (b"GIF8", ".gif"),
        (b"\x89PNG\r\n\x1a\n", ".png"),
        (b"\xff\xd8\xff", ".jpg"),
        (b"wOF2", ".woff2"),
        (b"<!--", ".html"),
        (b"<!doctype", ".html"),
        (b"<html", ".html"),
    ]
    low = head[:256].lstrip().lower()
    for sig, ext in sigs:
        if head.startswith(sig) or low.startswith(sig.lower()):
            return ext
    return None


def fixes_filename(name: str, head: bytes) -> str:
    """Ensure filename has a usable extension, using magic sniff as last resort."""
    ext = Path(name).suffix.lower()
    if ext and len(ext) > 1:
        return name
    guess = sniff_extension(head)
    return f"{name}{guess or '.bin'}"


def is_html_ct(ct: str) -> bool:
    return any(ct.startswith(p) for p in _HTML_CT)


# ==================================================== segmented downloader
class ProgressTracker:
    """Resume + tracking for the segmented downloader."""

    def __init__(self, dest: Path, total: int, n_parts: int):
        self.dest = dest
        self.total = total
        self.n_parts = n_parts
        self.side = Path(f"{dest}.progress")
        self._progress: dict[int, int] = {}

    def load(self) -> None:
        if not self.side.exists():
            return
        try:
            data = json.loads(self.side.read_text())
            if data.get("total") == self.total:
                self._progress = {int(k): int(v) for k, v in data.get("progress", {}).items()}
        except Exception:  # noqa: BLE001
            pass

    def set(self, part: int, done: int) -> None:
        self._progress[part] = done
        try:
            self.side.write_text(json.dumps(
                {"total": self.total, "progress": self._progress}))
        except Exception:  # noqa: BLE001
            pass

    def done_total(self) -> int:
        return sum(self._progress.values())

    def cleanup(self) -> None:
        try:
            self.side.unlink(missing_ok=True)
        except Exception:  # noqa: BLE001
            pass


async def segmented_download(
    url: str,
    dest: Path,
    total: int,
    *,
    headers: dict[str, str] | None = None,
    n_parts: int = 16,
    tracker: Callable[[int, int], None] | None = None,
    cancel: Callable[[], bool] | None = None,
) -> None:
    """Parallel ranged download with resume. `total` must be accurate."""
    headers = dict(headers or {})
    dest.parent.mkdir(parents=True, exist_ok=True)
    n_parts = max(1, min(n_parts, Config.SEGMENTS))
    tracker_ = ProgressTracker(dest, total, n_parts)
    tracker_.load()

    if not dest.exists() or dest.stat().st_size != total:
        fd = os.open(dest, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
        try:
            try:
                os.posix_fallocate(fd, 0, total)
            except OSError:
                os.ftruncate(fd, total)
        finally:
            os.close(fd)

    bounds = [(i * total) // n_parts for i in range(n_parts + 1)]
    timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_read=180)
    connector = aiohttp.TCPConnector(limit=n_parts * 2, ttl_dns_cache=600)
    async with aiohttp.ClientSession(
            timeout=timeout, connector=connector, headers=headers) as session:

        async def one(part_idx: int) -> None:
            start, end = bounds[part_idx], bounds[part_idx + 1] - 1
            already = tracker_._progress.get(part_idx, 0)
            pos = start + already
            for attempt in range(4):
                if cancel and cancel():
                    raise CancelledTransfer
                if pos > end:
                    return
                hdr = {"Range": f"bytes={pos}-{end}"}
                try:
                    async with session.get(url, headers=hdr) as resp:
                        if resp.status not in (200, 206):
                            raise DownloadError(f"Chunk HTTP {resp.status}")
                        if resp.status == 200 and already == 0 and total > 0:
                            raise DownloadError(
                                "Server collapsed Range; use single stream.")
                        fd = os.open(dest, os.O_RDWR)
                        try:
                            async for block in resp.content.iter_chunked(256 * 1024):
                                if cancel and cancel():
                                    raise CancelledTransfer
                                if not block:
                                    continue
                                await asyncio.get_running_loop().run_in_executor(
                                    None, os.pwrite, fd, block, pos)
                                pos += len(block)
                                tracker_.set(part_idx, pos - start)
                                if tracker:
                                    tracker(tracker_.done_total(), total)
                        finally:
                            os.close(fd)
                    if pos <= end:
                        raise DownloadError("Short range read")
                    return
                except (aiohttp.ClientError, asyncio.TimeoutError, DownloadError) as exc:
                    log.warning("Part %d attempt %d: %s", part_idx, attempt + 1, exc)
                    await asyncio.sleep(1 + attempt)
                    if attempt == 3:
                        raise

        await asyncio.gather(*[one(i) for i in range(n_parts)])
    tracker_.cleanup()


async def single_stream_download(
    url: str,
    dest: Path,
    *,
    headers: dict[str, str] | None = None,
    tracker: Callable[[int, int], None] | None = None,
    cancel: Callable[[], bool] | None = None,
    expected_total: int = 0,
) -> int:
    headers = dict(headers or {})
    timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_read=180)
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        async with session.get(url) as resp:
            if resp.status >= 400:
                raise DownloadError(f"HTTP {resp.status} {resp.reason}")
            total = expected_total or int(resp.headers.get("Content-Length") or 0)
            got = 0
            with open(dest, "wb") as fh:
                async for block in resp.content.iter_chunked(1024 * 1024):
                    if cancel and cancel():
                        raise CancelledTransfer
                    fh.write(block)
                    got += len(block)
                    if tracker:
                        tracker(got, total or got)
            return got


# ============================================================ pipeline entry
async def obtain_media(
    url: str,
    workdir: Path,
    *,
    task=None,
    override_name: str | None = None,
    headers: dict[str, str] | None = None,
    cookies: str | None = None,
    basic_auth: tuple[str, str] | None = None,
    expected: str | None = None,   # "video" | "audio" | "file" | None
) -> tuple[Path, dict]:
    """Resolve + download. Returns (path, meta {content_type, size, final_url})."""
    await assert_public_url(url)
    from handlers.resolver import fetch
    plan = await fetch(url, headers=headers, cookies=cookies, basic_auth=basic_auth)

    # ---- yt-dlp / HLS / DASH path
    if plan.kind in ("ytdlp", "hls", "dash"):
        path = await _ytdlp_download(plan.url, workdir, task=task,
                                     override_name=override_name)
        return path, {"final_url": plan.url, "content_type": "",
                      "size": path.stat().st_size}

    # ---- direct file path
    check_disk_space(workdir, plan.size or plan.head.get("length") or 512 * 1024 * 1024)
    if plan.head.get("size"):
        check_disk_space(workdir, int(plan.head["size"]))

    name = override_name or plan.filename or f"download_{int(time.time())}"
    dest = workdir / safe_filename(name)

    def on_prog(done: int, total: int) -> None:
        if task is not None:
            task.on_progress("download", done, total)

    def is_cancel() -> bool:
        return bool(task is not None and task.is_cancelled())

    plan_headers = dict(headers or {})
    if plan.headers:
        plan_headers.update(plan.headers)
    if cookies:
        plan_headers["Cookie"] = cookies

    have_ranges = bool(plan.head.get("ranges"))
    total = int(plan.head.get("length") or 0)

    if have_ranges and total >= 32 * 1024 * 1024:
        try:
            await segmented_download(
                plan.url, dest, total, headers=plan_headers,
                tracker=on_prog, cancel=is_cancel,
            )
        except DownloadError as exc:
            log.info("Segmented failed (%s) — falling back to single stream", exc)
            if dest.exists():
                dest.unlink(missing_ok=True)
            await single_stream_download(
                plan.url, dest, headers=plan_headers,
                tracker=on_prog, cancel=is_cancel, expected_total=total,
            )
    else:
        await single_stream_download(
            plan.url, dest, headers=plan_headers,
            tracker=on_prog, cancel=is_cancel, expected_total=total,
        )

    # ---- post-download sanity
    await _sanity_check(dest, plan, expected=expected)
    with dest.open("rb") as fh:
        head = fh.read(256)
    final_name = override_name or fixes_filename(dest.name, head)
    if final_name != dest.name:
        new = dest.with_name(safe_filename(final_name))
        dest.rename(new)
        dest = new
    return dest, {"final_url": plan.url,
                  "content_type": plan.head.get("content_type", ""),
                  "size": dest.stat().st_size}


async def _sanity_check(dest: Path, plan, *, expected: str | None) -> None:
    size = dest.stat().st_size
    ct = plan.head.get("content_type", "").lower()
    if size < Config.MIN_FILE_BYTES:
        raise DownloadError(
            f"Downloaded file is suspiciously small ({humanize_bytes(size)}). "
            f"This usually means the link returned a page or a redirect stub, "
            f"not the actual media."
        )
    if is_html_ct(ct):
        raise DownloadError(
            "Server returned an HTML page instead of a file — the link is a "
            "web page, not a direct download. Send the underlying video/page "
            "link so it can go through the extractor pipeline."
        )
    if expected == "video" and is_html_ct(ct):
        raise DownloadError("HTML page returned where a video was expected.")
    declared = plan.head.get("length")
    if declared and int(declared) > 0:
        delta = abs(int(declared) - size)
        if delta > max(64 * 1024, int(declared) * 0.02):
            raise DownloadError(
                f"Size mismatch: expected {humanize_bytes(int(declared))}, "
                f"got {humanize_bytes(size)}. Rerun with /leech to retry."
            )


# ============================================================ yt-dlp bridge
async def _ytdlp_download(
    url: str, workdir: Path, *, task=None, override_name: str | None = None
) -> Path:
    from handlers.resolver import is_hls_fragment
    if is_hls_fragment(url):
        raise NotSupported(
            "This is a stream fragment, not a full link. Send the master .m3u8 "
            "or the page URL."
        )
    try:
        import yt_dlp  # noqa: F401
    except Exception as exc:  # noqa: BLE001
        raise DownloadError("yt-dlp not installed") from exc

    loop = asyncio.get_running_loop()

    def _run() -> Path:
        def hook(d: dict):
            if task is not None and task.is_cancelled():
                raise yt_dlp.utils.DownloadCancelled("cancelled")
            if d.get("status") == "downloading":
                cur = int(d.get("downloaded_bytes") or 0)
                tot = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
                loop.call_soon_threadsafe(task.on_progress, "download", cur, tot)

        outtmpl = str(workdir / "%(title).100B [%(id)s].%(ext)s")
        if override_name:
            p = workdir / safe_filename(override_name)
            base = p.stem
            ext = p.suffix
            outtmpl = str(workdir / f"{base} [%(id)s]{ext}") if ext else \
                str(workdir / f"{base} [%(id)s].%(ext)s")
        opts: dict[str, Any] = {
            "format": "bv*+ba/b",
            "merge_output_format": "mp4",
            "outtmpl": outtmpl,
            "noplaylist": True,
            "quiet": True,
            "no_warnings": True,
            "noprogress": True,
            "prefer_ffmpeg": True,
            "concurrent_fragment_downloads": max(1, Config.SEGMENTS),
            "progress_hooks": [hook],
            "continue_dl": True,
            "socket_timeout": 60,
        }
        if Config.YTDLP_IMPERSONATE:
            try:
                opts["impersonate"] = Config.YTDLP_IMPERSONATE
            except Exception:
                pass
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=True)
            if not isinstance(info, dict):
                raise DownloadError("yt-dlp returned no media.")
            req = (info.get("requested_downloads") or [])
            if req and req[0].get("filepath"):
                return Path(req[0]["filepath"])
            return Path(ydl.prepare_filename(info))

    try:
        path = await asyncio.to_thread(_run)
    except Exception as exc:  # noqa: BLE001
        if task is not None and task.is_cancelled():
            raise CancelledTransfer from exc
        raise DownloadError(f"yt-dlp: {exc}") from exc
    if not path.exists():
        files = [p for p in workdir.iterdir() if p.is_file()]
        if not files:
            raise DownloadError("yt-dlp produced no file.")
        path = max(files, key=lambda p: p.stat().st_mtime)
    return path


# ============================================================ legacy shims
# Kept so v1 consumers (`handlers/upload.py`, older `plugins/start.py`) do
# not break while the pipeline is gradually migrated to `obtain_media()`.
# Each shim forwards to the equivalent v2 path — no separate logic.
def is_url(text: str) -> bool:
    return bool(re.match(r"^https?://", (text or "").strip(), re.I))


def detect_kind(url: str) -> str:
    try:
        from handlers.resolver import KNOWN_VIDEO_HOST_RE
    except Exception:  # noqa: BLE001
        return "http"
    return "ytdlp" if KNOWN_VIDEO_HOST_RE.search(url or "") else "http"


async def download_http(task, url: str, workdir: Path) -> Path:
    """v1 signature: returns only the Path (v2 obtain_media returns (path, meta))."""
    path, _meta = await obtain_media(url, workdir, task=task)
    return path


async def download_ytdlp(task, url: str, workdir: Path) -> Path:
    return await _ytdlp_download(url, workdir, task=task)
