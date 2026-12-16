# UploadV3/handlers/archive.py
"""Archive engine: extract zip / rar / 7z / tar (password supported) and
create zip. Uses the 7z binary (p7zip-full) for everything except plain zip
which fast-paths through Python's zipfile."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import shutil
import time
import zipfile
from pathlib import Path

log = logging.getLogger("uploadv3.archive")

ARCHIVE_EXT = (
    ".zip", ".rar", ".7z", ".tar", ".gz", ".tgz",
    ".tar.gz", ".bz2", ".tbz2", ".tar.bz2", ".xz", ".txz", ".tar.xz",
)
MAX_TOTAL_EXTRACTED_BYTES = 10 * 1024 ** 3


class ArchiveError(Exception):
    pass


def is_archive(name: str) -> bool:
    lower = (name or "").lower()
    return any(lower.endswith(ext) for ext in ARCHIVE_EXT)


def _require_7z() -> str:
    binary = shutil.which("7z")
    if not binary:
        raise ArchiveError("7z is not installed (install p7zip-full).")
    return binary


def _safe_join(base: Path, name: str) -> Path:
    parts = [p for p in name.replace("\\", "/").split("/") if p not in ("", ".", "..")]
    target = (base / Path(*parts)).resolve()
    base_resolved = base.resolve()
    if not str(target).startswith(str(base_resolved)):
        raise ArchiveError(f"Unsafe archive member path: {name}")
    return target


async def _run(cmd: list[str], cancel_check=None, timeout: int = 3600) -> tuple[int, bytes, bytes]:
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    deadline = time.monotonic() + timeout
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
            return -1, b"", b"cancelled"
        if time.monotonic() > deadline:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()
            return -2, b"", b"timeout"
        await asyncio.sleep(0.25)
    try:
        out, err = await proc.communicate()
    except Exception:  # noqa: BLE001
        out, err = b"", b""
    return (proc.returncode or 0), (out or b""), (err or b"")


async def _extract_zip_py(src: Path, dest_dir: Path, password: str | None, cancel_check=None) -> None:
    def _sync() -> None:
        try:
            with zipfile.ZipFile(src) as zf:
                if password:
                    zf.setpassword(password.encode())
                total = 0
                for info in zf.infolist():
                    if cancel_check and cancel_check():
                        raise ArchiveError("cancelled")
                    target = _safe_join(dest_dir, info.filename)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    if info.is_dir():
                        continue
                    total += int(info.file_size or 0)
                    if total > MAX_TOTAL_EXTRACTED_BYTES:
                        raise ArchiveError("Extracted size limit exceeded.")
                    with zf.open(info) as fsrc, open(target, "wb") as fdst:
                        shutil.copyfileobj(fsrc, fdst, length=1024 * 1024)
        except (zipfile.BadZipFile, RuntimeError, NotImplementedError) as exc:
            raise ArchiveError(f"zip extraction failed: {exc}") from exc

    await asyncio.to_thread(_sync)


async def _extract_7z(src: Path, dest_dir: Path, password: str | None, cancel_check=None) -> None:
    binary = _require_7z()
    cmd = [
        binary, "x", str(src), f"-o{dest_dir}", "-y",
        (f"-p{password}" if password else "-p"),
        "-bd",
    ]
    rc, _out, err = await _run(cmd, cancel_check)
    if rc == -1:
        raise ArchiveError("cancelled")
    if rc == -2:
        raise ArchiveError("archive extraction timed out")
    if rc != 0:
        msg = err.decode("utf-8", "ignore").strip() or f"7z exit {rc}"
        low = msg.lower()
        if "wrong password" in low or "can not open encrypted archive" in low or "password" in low and "error" in low:
            raise ArchiveError("Wrong archive password.")
        raise ArchiveError(f"7z failed: {msg[:300]}")


async def extract(src: Path, dest_dir: Path, password: str | None,
                  cancel_check=None) -> list[Path]:
    dest_dir.mkdir(parents=True, exist_ok=True)
    lower = src.name.lower()
    if password is None and lower.endswith(".zip"):
        try:
            await _extract_zip_py(src, dest_dir, None, cancel_check)
        except ArchiveError:
            await _extract_7z(src, dest_dir, None, cancel_check)
    else:
        await _extract_7z(src, dest_dir, password, cancel_check)

    files: list[Path] = []
    for entry in sorted(dest_dir.rglob("*")):
        if entry.is_file() and entry.stat().st_size > 0:
            files.append(entry)
    return files


async def create_zip(sources: list[Path], dest: Path, cancel_check=None) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)

    def _sync() -> None:
        with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            for path in sources:
                if cancel_check and cancel_check():
                    raise ArchiveError("cancelled")
                if not path.exists():
                    continue
                if path.is_dir():
                    base = path.parent
                    for entry in path.rglob("*"):
                        if entry.is_file():
                            if cancel_check and cancel_check():
                                raise ArchiveError("cancelled")
                            zf.write(entry, arcname=str(entry.relative_to(base)))
                else:
                    zf.write(path, arcname=path.name)

    await asyncio.to_thread(_sync)
    if not dest.exists() or dest.stat().st_size == 0:
        raise ArchiveError("zip creation failed")
    return dest
