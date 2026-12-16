# UploadV3/handlers/resolver.py
"""All link resolvers and the resolve pipeline, merged into one file.

Sections (read top to bottom):
    1. Module docstring (here)
    2. Imports
    3. Public exceptions  (moved here from handlers/download.py so the
                           dependency chain handlers.resolver → handlers.download
                           stays acyclic; re-exported from handlers.download)
    4. Shared helpers     (assert_public_url, redirect unwrap, HLS detect)
    5. Base dataclass / class + registry (@register)
    6. Generic HTML scraper
    7. Host resolvers    (one class per host; add a new one with @register)
    8. Pipeline          (probe → classify → dispatch)

Public API (identical to the old resolvers/ package):
    fetch(url, *, headers, cookies, basic_auth) -> ResolvedPlan
    classify(url, head) -> str
    _classify(url, head) -> str        # kept for backward compat
    ALL_RESOLVERS  /  RESOLVERS        # alias
    SUPPORTED_HOSTS: list[str]
    ResolvedPlan, BaseResolver, register
    DownloadError, NotSupported, CaptchaRequired, CancelledTransfer
    assert_public_url
    is_hls_fragment, unwrap_redirect, normalise
    KNOWN_VIDEO_HOST_RE
    scrape        # generic scraper, used by /grab
"""
from __future__ import annotations

# ---- stdlib
import asyncio
import base64
import ipaddress
import json
import logging
import re
import socket
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urljoin, urlparse, urlunparse

# ---- third party
import aiohttp
from bs4 import BeautifulSoup

# ---- local
from core.config import Config

# Preserve both loggers exactly as before
log = logging.getLogger("uploadv3.resolvers")          # registry / registration
pipeline_log = logging.getLogger("uploadv3.pipeline")  # probe / classify / dispatch


# ===================================================================
# ================  3. PUBLIC EXCEPTIONS   ==========================
# ===================================================================
class DownloadError(Exception):
    pass


class NotSupported(DownloadError):
    pass


class CaptchaRequired(DownloadError):
    pass


class CancelledTransfer(Exception):
    pass


# ===================================================================
# ================  4. SHARED HELPERS  ==============================
# ===================================================================
async def assert_public_url(url: str) -> None:
    """SSRF guard: refuse private / loopback / reserved targets by DNS."""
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


_KNOWN_WRAPPERS = (
    ("google.com/url", "url"),
    ("google.com/goto", "url"),
    ("www.google.com/url", "url"),
    ("www.google.com/goto", "url"),
    ("l.facebook.com", "url"),
    ("l.instagram.com", "u"),
    ("out.reddit.com", "url"),
)


def unwrap_redirect(url: str) -> str:
    """Decode well-known redirector wrappers without hitting the network."""
    try:
        parsed = urlparse(url)
    except Exception:
        return url
    host = (parsed.hostname or "").lower()
    qs = parse_qs(parsed.query)
    for wrapper_host, key in _KNOWN_WRAPPERS:
        if host.endswith(wrapper_host) and qs.get(key):
            return unwrap_redirect(qs[key][0])
    shorteners = ("t.co", "bit.ly", "tinyurl.com", "goo.gl", "ow.ly", "buff.ly")
    if any(host == s or host.endswith("." + s) for s in shorteners):
        return url          # the probe step follows these
    return url


def normalise(url: str) -> str:
    url = (url or "").strip()
    if not url:
        raise NotSupported("Empty URL.")
    if not re.match(r"^https?://", url, re.I):
        url = "https://" + url
    p = urlparse(url)
    return urlunparse((p.scheme.lower(), p.netloc.lower(),
                       p.path or "/", p.params, p.query, ""))


_FRAGMENT_RE = re.compile(
    r"\.(?:m4s|ts|aac|init-v\d+[^/]*\.mp4|frag\d+|chunk\d+)(?:$|[?#])", re.I)


def is_hls_fragment(url: str) -> bool:
    """True for HLS/DASH chunk / init segment URLs (never for the playlist)."""
    return bool(_FRAGMENT_RE.search((urlparse(url).path or "")))


# ===================================================================
# ================  5. BASE CLASS + REGISTRY  =======================
# ===================================================================
@dataclass
class ResolvedPlan:
    kind: str                                    # direct | ytdlp | hls | dash | html
    url: str
    filename: str | None = None
    size: int | None = None
    headers: dict[str, str] | None = None
    head: dict[str, Any] | None = None


class BaseResolver:
    name: str = "base"
    display: str | None = None   # human name used by SUPPORTED_HOSTS

    def can_handle(self, url: str) -> bool:
        raise NotImplementedError

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        raise NotImplementedError

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__}>"


ALL_RESOLVERS: list[BaseResolver] = []
RESOLVERS = ALL_RESOLVERS                # backward-compat alias
SUPPORTED_HOSTS: list[str] = []


def register(cls):
    """Class decorator. Add one new resolver = '... @register\\nclass X(BaseResolver):'."""
    try:
        instance = cls()
        ALL_RESOLVERS.append(instance)
        if getattr(cls, "display", None):
            SUPPORTED_HOSTS.append(cls.display)
        log.info("Resolver ready: %s", cls.__name__)
    except Exception as exc:  # noqa: BLE001
        log.warning("Resolver init failed (%s): %s", cls.__name__, exc)
    return cls


# ===================================================================
# ================  6. GENERIC HTML SCRAPER  ========================
# ===================================================================
_MEDIA_URL_RE = re.compile(
    r"https?://[^\s\"'<>]+?\.(?:m3u8|mpd|mp4|mkv|webm|ts|m4s)(?:\?[^\s\"'<>]*)?",
    re.I,
)


async def scrape(url: str, extra_headers: dict | None = None,
                 cookies: str | None = None) -> list[str]:
    """Extract media URLs from a page. Used by /grab."""
    headers = {"User-Agent": Config.DEFAULT_UA, "Accept": "text/html,*/*"}
    if extra_headers:
        headers.update(extra_headers)
    if cookies:
        headers["Cookie"] = cookies

    timeout = aiohttp.ClientTimeout(total=None, connect=20, sock_read=30)
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
        async with s.get(url, allow_redirects=True) as resp:
            if resp.status >= 400:
                return []
            html = await resp.text(errors="ignore")
            base = str(resp.url)

    found: list[str] = []

    def add(candidate: str | None) -> None:
        if not candidate:
            return
        abs_url = urljoin(base, candidate)
        if abs_url and abs_url not in found:
            found.append(abs_url)

    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["video", "source"]):
        add(tag.get("src"))
    for meta in soup.find_all("meta"):
        prop = (meta.get("property") or meta.get("name") or "").lower()
        if prop in ("og:video", "og:video:url", "og:video:secure_url",
                    "twitter:player:stream"):
            add(meta.get("content"))

    for script in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(script.string or "")
        except Exception:
            continue
        for key in ("contentUrl", "embedUrl"):
            if isinstance(data, dict) and data.get(key):
                add(data[key])

    for match in _MEDIA_URL_RE.finditer(html):
        add(match.group(0))

    return found


# ===================================================================
# ================  7. HOST RESOLVERS  ==============================
# Each section = one host. To add a host: append one class decorated
# with @register. Keep `display=...` if you want it listed by /supported.
# ===================================================================

# ----- Google Drive -------------------------------------------------
_DRIVE_FILE = re.compile(
    r"drive\.google\.com/(?:file/d/|open\?id=|uc\?.*?id=)([\w-]{10,})", re.I)
_DRIVE_FOLDER = re.compile(
    r"drive\.google\.com/drive/(?:u/\d+/)?folders/([\w-]{10,})", re.I)


@register
class GDriveResolver(BaseResolver):
    name = "gdrive"
    display = "Google Drive"

    def can_handle(self, url: str) -> bool:
        return "drive.google.com" in url or "docs.google.com/uc" in url

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        m = _DRIVE_FILE.search(url)
        if not m:
            if _DRIVE_FOLDER.search(url):
                raise NotImplementedError(
                    "Google Drive folders are not auto-zipped here. Open the "
                    "folder, copy each file's share link, or use /jdleech.")
            raise NotImplementedError("Unrecognised Google Drive URL.")
        file_id = m.group(1)
        direct = f"https://drive.google.com/uc?export=download&id={file_id}"
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as s:
            async with s.get(direct, headers={"User-Agent": Config.DEFAULT_UA}) as r:
                html = await r.text(errors="ignore")
        tm = re.search(r"confirm=([0-9A-Za-z_-]+)", html)
        fn = re.search(r'<span class="uc-name-size">.*?<a[^>]*>([^<]+)</a>', html)
        filename = fn.group(1) if fn else None
        if tm:
            direct = (f"https://drive.google.com/uc?export=download&"
                      f"confirm={tm.group(1)}&id={file_id}")
        return ResolvedPlan(kind="direct", url=direct, filename=filename)


# ----- Dropbox ------------------------------------------------------
@register
class DropboxResolver(BaseResolver):
    name = "dropbox"
    display = "Dropbox"

    def can_handle(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return host.endswith("dropbox.com") or host.endswith("dl.dropboxusercontent.com")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        if "dl=" in url:
            direct = re.sub(r"dl=0", "dl=1", url)
        else:
            direct = url + ("&" if "?" in url else "?") + "dl=1"
        name = urlparse(url).path.rsplit("/", 1)[-1]
        return ResolvedPlan(kind="direct", url=direct, filename=name or None)


# ----- OneDrive / SharePoint ---------------------------------------
@register
class OneDriveResolver(BaseResolver):
    name = "onedrive"
    display = "OneDrive / SharePoint"

    def can_handle(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return (host in {"1drv.ms", "onedrive.live.com"}
                or host.endswith("sharepoint.com")
                or host.endswith("microsoft365.com"))

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        encoded = base64.urlsafe_b64encode(url.encode()).decode().rstrip("=")
        api = f"https://api.onedrive.com/v1.0/shares/u!{encoded}/root"
        headers = {"User-Agent": Config.DEFAULT_UA}
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
            async with s.get(f"{api}?$select=name,size,content.downloadUrl") as r:
                if r.status != 200:
                    raise NotImplementedError(
                        "OneDrive public API could not resolve this link "
                        "(private file or share requires auth).")
                data = await r.json()
        download_url = (data.get("content") or {}).get("downloadUrl")
        if not download_url:
            raise NotImplementedError("No OneDrive download URL in metadata.")
        return ResolvedPlan(kind="direct", url=download_url, filename=data.get("name"))


# ----- GitHub releases / raw --------------------------------------
@register
class GithubResolver(BaseResolver):
    name = "github"
    display = "GitHub releases"

    def can_handle(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return host == "github.com" and (
            "/releases/download/" in url or "/archive/" in url or "/raw/" in url)

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        name = url.split("?")[0].rstrip("/").rsplit("/", 1)[-1]
        return ResolvedPlan(kind="direct", url=url, filename=name or None)


# ----- Archive.org -------------------------------------------------
@register
class ArchiveOrgResolver(BaseResolver):
    name = "archive_org"
    display = "Archive.org"

    def can_handle(self, url: str) -> bool:
        return (urlparse(url).hostname or "").lower().endswith("archive.org")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        name = url.split("?")[0].rstrip("/").rsplit("/", 1)[-1]
        return ResolvedPlan(kind="direct", url=url, filename=name or None)


# ----- Mediafire ---------------------------------------------------
@register
class MediafireResolver(BaseResolver):
    name = "mediafire"
    display = "Mediafire"

    def can_handle(self, url: str) -> bool:
        return (urlparse(url).hostname or "").endswith("mediafire.com")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        timeout = aiohttp.ClientTimeout(total=30)
        headers = {"User-Agent": Config.DEFAULT_UA}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
            async with s.get(url) as r:
                html = await r.text(errors="ignore")
        m = re.search(r'href="(https?://download\d+\.mediafire\.com[^"]+)"', html)
        if not m:
            raise NotImplementedError(
                "Mediafire page didn't expose a direct download. The link may "
                "require captcha or login.")
        direct = m.group(1)
        nm = re.search(r'<div class="filename">([^<]+)</div>', html)
        return ResolvedPlan(kind="direct", url=direct,
                            filename=nm.group(1).strip() if nm else None)


# ----- Gofile ------------------------------------------------------
@register
class GofileResolver(BaseResolver):
    name = "gofile"
    display = "Gofile"

    def can_handle(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return host == "gofile.io" or host.endswith(".gofile.io")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        m = re.search(r"/d/([\w-]+)", url) or re.search(r"[?&]c=([\w-]+)", url)
        if not m:
            raise NotImplementedError("Gofile: no content id in URL.")
        content_id = m.group(1)
        timeout = aiohttp.ClientTimeout(total=30)
        headers = {"User-Agent": Config.DEFAULT_UA}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
            async with s.get("https://api.gofile.io/servers") as r:
                data = await r.json()
            server = (data.get("data") or {}).get("servers", [{}])
            server_name = server[0].get("name") if server else "store1"
            api = f"https://{server_name}.gofile.io/content"
            async with s.get(api, params={"contentId": content_id}) as r:
                info = await r.json()
        d = (info.get("data") or {})
        contents = d.get("contents")
        if not contents:
            raise NotImplementedError("Gofile: no contents (may require password).")
        files = list(contents.values())
        files.sort(key=lambda f: int(f.get("size") or 0), reverse=True)
        best = files[0]
        return ResolvedPlan(kind="direct", url=best["link"], filename=best.get("name"))


# ----- Pixeldrain --------------------------------------------------
@register
class PixeldrainResolver(BaseResolver):
    name = "pixeldrain"
    display = "Pixeldrain"

    def can_handle(self, url: str) -> bool:
        return (urlparse(url).hostname or "").endswith("pixeldrain.com")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        m = re.search(r"/u/([\w-]+)", url) or re.search(r"/api/file/([\w-]+)", url)
        if not m:
            raise NotImplementedError(
                "Pixeldrain: only /u/<id> links supported (albums not yet).")
        fid = m.group(1)
        return ResolvedPlan(kind="direct",
                            url=f"https://pixeldrain.com/api/file/{fid}?download")


# ----- Streamtape --------------------------------------------------
@register
class StreamtapeResolver(BaseResolver):
    name = "streamtape"
    display = "Streamtape"

    def can_handle(self, url: str) -> bool:
        return "streamtape." in (urlparse(url).hostname or "")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        timeout = aiohttp.ClientTimeout(total=30)
        headers = {"User-Agent": Config.DEFAULT_UA}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
            async with s.get(url) as r:
                html = await r.text(errors="ignore")
        m = re.search(
            r'id="ideoolink" style="display:none;">([^<]+)</div>\s*'
            r'<script[^>]*>\s*document\.getElementById\([\'"]ideoolink[\'"]\)'
            r'\.innerHTML\s*=\s*[\'"]([^\'"]+)[\'"]\s*\+\s*[\'"]([^\'"]+)',
            html)
        if m:
            return ResolvedPlan(kind="direct", url=m.group(2) + m.group(3))
        m = re.search(r"sources\s*=\s*\[\[.*?file['\"]?\s*:\s*['\"]([^'\"]+)", html, re.S)
        if m:
            return ResolvedPlan(kind="direct", url=m.group(1))
        raise NotImplementedError(
            "Streamtape page shape changed (or requires captcha). Try /cookies "
            "to add your session cookie for streamtape, or /jdleech.")


# ----- Terabox (intentionally unsupported; use /jdleech) ----------
@register
class TeraboxResolver(BaseResolver):
    name = "terabox"
    display = "Terabox (via /jdleech)"

    def can_handle(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return any(host.endswith(h) for h in
                   ("terabox.com", "teraboxapp.com", "1024tera.com",
                    "freeterabox.com", "nephobox.com"))

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        raise NotImplementedError(
            "Terabox is currently not supported in-built (the site rotates "
            "anti-bot tokens weekly). Use /jdleech <link> — JDownloader "
            "handles it and comes back through the same upload pipeline.")


# ----- Mega (delegates to megatools when installed) ---------------
@register
class MegaResolver(BaseResolver):
    name = "mega"
    display = "Mega"

    def can_handle(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower()
        return host in ("mega.nz", "mega.co.nz")

    async def resolve(self, url: str, ctx: dict | None = None) -> ResolvedPlan:
        import shutil
        if shutil.which("megadl") is None:
            raise NotImplementedError(
                "Mega requires megatools (megadl). Not installed on this "
                "deployment; use /jdleech which handles Mega via JDownloader.")
        tmp = Path(tempfile.mkdtemp(prefix="mega_"))
        try:
            proc = await asyncio.create_subprocess_exec(
                "megadl", "--path", str(tmp), url,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            await proc.communicate()
        except Exception as exc:  # noqa: BLE001
            raise NotImplementedError(f"megadl failed: {exc}") from exc
        files = [p for p in tmp.rglob("*") if p.is_file()]
        if not files:
            raise NotImplementedError(
                "megadl produced no file (link dead or protected).")
        f = max(files, key=lambda p: p.stat().st_size)
        return ResolvedPlan(kind="direct", url=f.as_uri(), filename=f.name)


# ===================================================================
# ================  8. PIPELINE  ====================================
# ===================================================================
async def _probe(url: str, extra_headers: dict | None = None,
                 cookies: str | None = None) -> dict:
    headers = {
        "User-Agent": Config.DEFAULT_UA,
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if extra_headers:
        headers.update(extra_headers)
    if cookies:
        headers["Cookie"] = cookies

    out = {"length": 0, "content_type": "", "ranges": False, "final_url": url}
    timeout = aiohttp.ClientTimeout(total=None, connect=20, sock_read=30)
    try:
        async with aiohttp.ClientSession(
                timeout=timeout, headers=headers, auto_decompress=True) as s:
            async with s.get(url, allow_redirects=True,
                             headers={"Range": "bytes=0-0"}) as resp:
                out["final_url"] = str(resp.url)
                out["status"] = resp.status
                ct = resp.headers.get("Content-Type", "").split(";")[0].strip()
                out["content_type"] = ct.lower()
                out["ranges"] = resp.headers.get("Accept-Ranges", "").lower() == "bytes" \
                    or out["status"] == 206
                if out["status"] == 206:
                    total = resp.headers.get("Content-Range", "").rsplit("/", 1)[-1]
                    if total.isdigit():
                        out["length"] = int(total)
                elif resp.headers.get("Content-Length"):
                    try:
                        out["length"] = int(resp.headers["Content-Length"])
                    except ValueError:
                        pass
                if not out["length"]:
                    out["head"] = await resp.content.read(64 * 1024)
    except aiohttp.ClientError as exc:
        raise DownloadError(f"Probe failed: {exc}") from exc
    return out


def _classify(url: str, head: dict) -> str:
    ct = (head.get("content_type") or "").lower()
    path_lower = (urlparse(url).path or "").lower()
    if is_hls_fragment(url):
        return "fragment"
    if path_lower.endswith(".m3u8") or "mpegurl" in ct:
        return "hls"
    if path_lower.endswith(".mpd") or "dash+xml" in ct:
        return "dash"
    if "text/html" in ct or "application/xhtml" in ct:
        return "html"
    if "text/plain" in ct and head.get("head", b"")[:200].lstrip()[:15].lower().startswith(
            (b"<!doctype", b"<html", b"<!--")):
        return "html"
    if any(t in ct for t in ("video/", "audio/", "image/", "application/pdf",
                             "application/zip", "application/octet-stream",
                             "application/x-", "application/vnd.",
                             "font/", "application/json")) and head.get("length"):
        return "direct"
    if head.get("length") and any(path_lower.endswith(e) for e in (
            ".mp4", ".mkv", ".webm", ".mp3", ".m4a", ".flac", ".pdf",
            ".zip", ".rar", ".7z", ".tar", ".gz", ".exe", ".apk", ".jpg",
            ".png", ".gif", ".webp", ".iso", ".epub", ".docx", ".xlsx")):
        return "direct"
    if head.get("length"):
        return "direct"
    return "html"


def classify(url: str, head: dict) -> str:
    """Public alias for _classify (kept for parity with the old API)."""
    return _classify(url, head)


KNOWN_VIDEO_HOST_RE = re.compile(
    r"(youtube\.com|youtu\.be|vimeo\.com|dailymotion\.com|twitter\.com|x\.com|"
    r"tiktok\.com|instagram\.com|facebook\.com|fb\.watch|reddit\.com|"
    r"twitch\.tv|soundcloud\.com|bilibili\.com|vk\.com|ok\.ru|"
    r"streamable\.com|rumble\.com|odysee\.com)",
    re.I,
)


def _filename_from(url: str) -> str | None:
    p = urlparse(url)
    name = unquote((p.path or "").rstrip("/").rsplit("/", 1)[-1])
    if not name or "." not in name:
        return None
    return name


async def fetch(url: str, *, headers: dict | None = None, cookies: str | None = None,
                basic_auth: tuple[str, str] | None = None) -> ResolvedPlan:
    """Resolve + classify a URL. Consistent behavior with the old pipeline."""
    url = normalise(unwrap_redirect(url))
    await assert_public_url(url)

    # 1) host resolvers
    for r in ALL_RESOLVERS:
        try:
            if r.can_handle(url):
                pipeline_log.info("Resolver %s handles %s", r.name, url)
                return await r.resolve(
                    url, ctx={"headers": headers, "cookies": cookies})
        except NotSupported:
            raise
        except Exception as exc:  # noqa: BLE001
            pipeline_log.warning("Resolver %s failed on %s: %s", r.name, url, exc)

    # 2) known video hosts → yt-dlp
    if KNOWN_VIDEO_HOST_RE.search(url):
        return ResolvedPlan(kind="ytdlp", url=url)

    # 3) probe + classify
    head = await _probe(url, extra_headers=headers, cookies=cookies)
    kind = _classify(head["final_url"], head)

    if kind == "fragment":
        raise NotSupported(
            "This URL is an HLS/DASH fragment (init/ts/m4s), not a downloadable "
            "media file. Send the master .m3u8 or the page URL instead.")
    if kind == "hls":
        return ResolvedPlan(kind="hls", url=head["final_url"])
    if kind == "dash":
        return ResolvedPlan(kind="dash", url=head["final_url"])
    if kind == "direct":
        fn = _filename_from(head.get("final_url") or url)
        return ResolvedPlan(kind="direct", url=head["final_url"],
                            filename=fn,
                            size=int(head.get("length") or 0) or None,
                            head=head)
    if kind == "html":
        return ResolvedPlan(kind="ytdlp", url=head["final_url"])

    raise NotSupported("Unknown link type.")


__all__ = [
    # pipeline
    "fetch", "classify", "_classify", "normalise", "unwrap_redirect",
    "is_hls_fragment", "KNOWN_VIDEO_HOST_RE",
    # base / registry
    "ResolvedPlan", "BaseResolver", "register",
    "ALL_RESOLVERS", "RESOLVERS", "SUPPORTED_HOSTS",
    # exceptions (re-exported by handlers.download)
    "DownloadError", "NotSupported", "CaptchaRequired", "CancelledTransfer",
    # helpers
    "assert_public_url", "scrape",
]
