# UploadV3/plugins/admin.py
import asyncio
import html
import os
import subprocess
import time

import aiohttp
from pyrogram import Client, filters
from pyrogram.errors import FloodWait

from core.config import Config
from handlers.download import (
    check_disk_space, humanize_bytes, humanize_seconds, single_stream_download,
)


@Client.on_message(filters.command("update") & filters.user(Config.OWNER_ID))
async def cmd_update(client, message):
    msg = await message.reply_text("Updating yt-dlp…")
    r = subprocess.run(["python", "-m", "pip", "install", "-q", "-U", "yt-dlp"],
                        capture_output=True, text=True, timeout=180)
    await msg.edit_text(
        f"yt-dlp update: exit={r.returncode}\n{(r.stderr or r.stdout or '')[:400]}")


@Client.on_message(filters.command("speedtest") & filters.user(Config.OWNER_ID))
async def cmd_speedtest(client, message):
    msg = await message.reply_text("Speedtest starting…")
    from pathlib import Path
    dest = Path(Config.DOWNLOAD_DIR) / f"speedtest_{int(time.time())}.bin"
    dest.parent.mkdir(parents=True, exist_ok=True)
    url = "https://speed.cloudflare.com/__down?bytes=100000000"  # ~100 MB
    t0 = time.monotonic()
    try:
        got = await single_stream_download(
            url, dest, expected_total=100_000_000,
            tracker=lambda d, t: None,
        )
    except Exception as exc:  # noqa: BLE001
        await msg.edit_text(f"Speedtest failed: {exc}")
        return
    dt = max(0.001, time.monotonic() - t0)
    mib = (got / 1024 / 1024) / dt
    dest.unlink(missing_ok=True)
    await msg.edit_text(
        f"<b>Speedtest</b>\nDownloaded {humanize_bytes(got)} in "
        f"{humanize_seconds(dt)} = <b>{mib:.2f} MiB/s</b>\n"
        f"(bottleneck is usually Telegram upload — re-run to see variance)")


@Client.on_message(filters.command("restart") & filters.user(Config.OWNER_ID))
async def cmd_restart(client, message):
    await message.reply_text("Restarting…")
    await asyncio.sleep(1)
    os._exit(0)


@Client.on_message(filters.command("stats") & filters.user(Config.OWNER_ID))
async def cmd_stats(client, message):
    users = await client.db.count_users()
    stats = await client.db.get_stats()
    active = len(client.tasks.all_active())
    await message.reply_text(
        f"<b>Bot stats</b>\n"
        f"Users: <b>{users}</b>\n"
        f"Active tasks: <b>{active}</b>\n"
        f"Downloads: <b>{stats['downloads']}</b> "
        f"({humanize_bytes(stats['download_bytes'])})\n"
        f"Uploads: <b>{stats['uploads']}</b> "
        f"({humanize_bytes(stats['upload_bytes'])})\n"
        f"Uptime: <b>{humanize_seconds(time.time() - client.start_time)}</b>\n"
        f"Premium: <b>{'yes' if client.user_premium else 'no'}</b>\n"
        f"Helpers online: <b>{len(getattr(client, 'helpers', []))}</b>")


@Client.on_message(filters.command("log") & filters.user(Config.OWNER_ID))
async def cmd_log(client, message):
    path = "/tmp/uploadv3.log"
    if not os.path.exists(path):
        await message.reply_text("No log file.")
        return
    await message.reply_document(path)


@Client.on_message(filters.command("ban") & filters.user(Config.OWNER_ID))
async def cmd_ban(client, message):
    if message.reply_to_message and message.reply_to_message.from_user:
        target = message.reply_to_message.from_user.id
    else:
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.reply_text("Reply to a user or pass /ban <id>.")
            return
        target = int(parts[1].strip())
    await client.db.ban_user(target)
    await message.reply_text(f"Banned {target}.")


@Client.on_message(filters.command("unban") & filters.user(Config.OWNER_ID))
async def cmd_unban(client, message):
    if message.reply_to_message and message.reply_to_message.from_user:
        target = message.reply_to_message.from_user.id
    else:
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.reply_text("Reply to a user or pass /unban <id>.")
            return
        target = int(parts[1].strip())
    await client.db.unban_user(target)
    await message.reply_text(f"Unbanned {target}.")


@Client.on_message(filters.command("broadcast") & filters.user(Config.OWNER_ID))
async def cmd_broadcast(client, message):
    reply = message.reply_to_message
    parts = (message.text or "").split(maxsplit=1)
    if reply is None and (len(parts) < 2 or not parts[1].strip()):
        await message.reply_text("Reply to a message or /broadcast <text>")
        return
    text = parts[1].strip() if len(parts) > 1 else ""
    ok = failed = 0
    async for uid in client.db.all_user_ids():
        try:
            if reply is not None:
                await reply.copy(uid)
            else:
                await client.send_message(uid, text)
            ok += 1
        except FloodWait as fw:
            await asyncio.sleep(int(fw.value) + 1)
            failed += 1
        except Exception:
            failed += 1
    await message.reply_text(f"Broadcast: {ok} ok, {failed} failed.")


@Client.on_message(filters.command("plugins") & filters.user(Config.OWNER_ID))
async def cmd_plugins(client, message):
    from pathlib import Path
    plugins = sorted(p.stem for p in Path("plugins").glob("*.py")
                     if not p.name.startswith("_"))
    disabled = await client.db.get_bot_setting("disabled_plugins") if False else []
    await message.reply_text("<b>Plugins</b>\n" + "\n".join(
        f"• <code>{p}</code>" for p in plugins) +
        "\n\n/plugin enable|disable|reload <name>")


@Client.on_message(filters.command("plugin") & filters.user(Config.OWNER_ID))
async def cmd_plugin(client, message):
    parts = (message.text or "").split()
    if len(parts) < 3:
        await message.reply_text("Usage: /plugin enable|disable|reload <name>")
        return
    action, name = parts[1].lower(), parts[2]
    from importlib import import_module, reload
    mod = f"plugins.{name}"
    try:
        if action == "reload":
            reload(import_module(mod))
            await message.reply_text(f"Reloaded {mod}.")
        else:
            await message.reply_text(
                "Plugin enable/disable requires a restart; toggle from "
                "config or use /restart.")
    except Exception as exc:  # noqa: BLE001
        await message.reply_text(f"Failed: {exc}")
