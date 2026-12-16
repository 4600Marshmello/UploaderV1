# UploadV3/plugins/start.py
import asyncio
import html
import re
from pathlib import Path

from pyrogram import Client, filters
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from core.config import Config
from handlers.download import humanize_bytes, is_url, safe_filename

URL_RE = re.compile(r"https?://[^\s]+", re.I)

HELP_TEXT = (
    "<b>Leech bot</b>\n"
    "\n"
    "<b>Main command</b>\n"
    "<code>/leech &lt;links&gt;</code>  — direct links / pages / hosts\n"
    "<code>/leech</code> (reply to a link or .txt) — batch\n"
    "\n"
    "<b>Flags</b>\n"
    "<code>-n name</code>     rename result\n"
    "<code>-e</code>           auto-extract archives\n"
    "<code>-z</code>           zip the result\n"
    "<code>-p pass</code>     archive password\n"
    "<code>-h \"H: v\"</code>   custom header\n"
    "<code>-au user</code>    basic auth user\n"
    "<code>-ap pass</code>    basic auth pass\n"
    "\n"
    "<b>Other commands</b>\n"
    "/grab &lt;page&gt;    — scan a page for links\n"
    "/jdleech &lt;link&gt; — JDownloader fallback\n"
    "/rss             — auto-leech feeds (owner)\n"
    "/resume          — retry crashed tasks\n"
    "/cancel /status  — task control\n"
    "/settings /bsettings\n"
    "\n"
    "<b>Limits</b>\n"
    "Up to 2 GiB per file (4 GiB with a Premium user session).\n"
    "Files above the limit are split (video: -c copy; other: .part001…)."
)

SUPPORTED_TEXT = (
    "<b>Supported links</b>\n"
    "• Direct files (any type), redirects & wrappers\n"
    "• Video sites via yt-dlp (1000+)\n"
    "• HLS .m3u8 / DASH .mpd\n"
    "• Google Drive (file), Dropbox, OneDrive/SharePoint, Mediafire, Gofile, "
    "Pixeldrain, GitHub releases, Archive.org, Streamtape\n"
    "• Telegram files & t.me links\n"
    "• JDownloader via <code>/jdleech</code>\n"
    "• Terabox / Mega / Streamtape-distributed hosts — recommend /jdleech\n"
    "\n"
    "The bot refuses torrents, magnets and .torrent files."
)

ABOUT_TEXT = "<b>UploadV3</b> — an honest fast leech bot."


async def _ensure_user(client, message) -> bool:
    user = message.from_user
    if user is None:
        return True
    if await client.db.is_banned(user.id):
        await message.reply_text("You are banned.")
        return False
    await client.db.add_user(user.id)
    return True


def _parse_leech_args(text: str) -> tuple[list[str], dict]:
    """Return (urls, options) from a /leech message."""
    urls = URL_RE.findall(text or "")
    opts = {"name": None, "extract": False, "zip": False, "password": None,
            "headers": {}, "basic_user": None, "basic_pass": None}
    tokens = (text or "").split()
    i = 1  # skip command
    while i < len(tokens):
        t = tokens[i]
        if t == "-n" and i + 1 < len(tokens):
            opts["name"] = tokens[i + 1]; i += 2
        elif t == "-p" and i + 1 < len(tokens):
            opts["password"] = tokens[i + 1]; i += 2
        elif t == "-e":
            opts["extract"] = True; i += 1
        elif t == "-z":
            opts["zip"] = True; i += 1
        elif t == "-h" and i + 1 < len(tokens):
            h = tokens[i + 1]
            if ":" in h:
                k, v = h.split(":", 1); opts["headers"][k.strip()] = v.strip()
            i += 2
        elif t == "-au" and i + 1 < len(tokens):
            opts["basic_user"] = tokens[i + 1]; i += 2
        elif t == "-ap" and i + 1 < len(tokens):
            opts["basic_pass"] = tokens[i + 1]; i += 2
        else:
            i += 1
    return urls, opts


@Client.on_message(filters.command("start") & filters.private)
async def cmd_start(client, message):
    if not await _ensure_user(client, message):
        return
    name = html.escape(message.from_user.first_name or "there")
    limit = humanize_bytes(client.max_file_size)
    await message.reply_text(
        f"👋 Hello <b>{name}</b>\nUpload limit: <b>{limit}</b>\n\n"
        "Send a link or use /leech.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("❓ Help", callback_data="panel#help"),
             InlineKeyboardButton("🔗 Supported", callback_data="panel#supported")],
        ]),
        disable_web_page_preview=True,
    )


@Client.on_message(filters.command("help") & filters.private)
async def cmd_help(client, message):
    if not await _ensure_user(client, message):
        return
    await message.reply_text(HELP_TEXT, disable_web_page_preview=True)


@Client.on_message(filters.command("supported") & filters.private)
async def cmd_supported(client, message):
    if not await _ensure_user(client, message):
        return
    await message.reply_text(SUPPORTED_TEXT, disable_web_page_preview=True)


@Client.on_message(filters.command("leech") & filters.private)
async def cmd_leech(client, message):
    if not await _ensure_user(client, message):
        return

    text = message.text or ""
    urls, opts = _parse_leech_args(text)
    if not urls and message.reply_to_message:
        reply = message.reply_to_message
        rtext = reply.text or reply.caption or ""
        urls = URL_RE.findall(rtext)
        if not urls and reply.document and reply.document.file_name and \
                reply.document.file_name.lower().endswith(".txt"):
            tmp = Path(Config.DOWNLOAD_DIR) / f"batch_{message.id}.txt"
            tmp.parent.mkdir(parents=True, exist_ok=True)
            await reply.download(file_name=str(tmp))
            txt = tmp.read_text(errors="ignore")
            urls = URL_RE.findall(txt)
            tmp.unlink(missing_ok=True)
    if not urls:
        await message.reply_text(
            "Usage: <code>/leech &lt;url&gt;</code>, reply to a link, "
            "or reply to a .txt with one URL per line."
        )
        return

    # batch mode
    if len(urls) > 1:
        summary = await message.reply_text(
            f"Queueing <b>{len(urls)}</b> links…"
        )
        queued = 0
        for u in urls:
            try:
                task = await client.tasks.create(
                    message.from_user.id, message.chat.id, message.id,
                    {"type": "http", "url": u},
                    output_name=opts["name"], archive=opts["extract"],
                    password=opts["password"], zip_mode=opts["zip"],
                )
                asyncio.create_task(task.run())
                queued += 1
                await asyncio.sleep(0.35)
            except Exception as exc:  # noqa: BLE001
                await message.reply_text(f"Failed to queue {u}: {exc}")
        await summary.edit_text(
            f"Queued <b>{queued}/{len(urls)}</b> links. Use /status.")
        return

    # single
    try:
        task = await client.tasks.create(
            message.from_user.id, message.chat.id, message.id,
            {"type": "http", "url": urls[0]},
            output_name=opts["name"], archive=opts["extract"],
            password=opts["password"], zip_mode=opts["zip"],
        )
        asyncio.create_task(task.run())
    except Exception as exc:  # noqa: BLE001
        await message.reply_text(f"Could not start task: {exc}")


@Client.on_message(filters.command("resume") & filters.private)
async def cmd_resume(client, message):
    if not await _ensure_user(client, message):
        return
    try:
        docs = await client.db.pending_tasks()
    except Exception:  # noqa: BLE001
        await message.reply_text("Database error.")
        return
    if not docs:
        await message.reply_text("No interrupted tasks.")
        return
    from handlers.handler import _requeue           # <-- Task A
    resumed = 0
    for doc in docs:
        try:
            await _requeue(client, doc)
            resumed += 1
        except Exception as exc:  # noqa: BLE001
            await message.reply_text(f"Cannot resume {doc.get('_id')}: {exc}")
    await message.reply_text(f"Resumed {resumed} task(s).")


@Client.on_message(filters.command("cancel") & filters.private)
async def cmd_cancel(client, message):
    if not await _ensure_user(client, message):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) > 1 and parts[1].strip():
        target = parts[1].strip()
        task = client.tasks.get(target)
        if task is None or (task.user_id != message.from_user.id and
                            message.from_user.id != Config.OWNER_ID):
            await message.reply_text("No such task.")
            return
        task.cancel()
        await message.reply_text(f"Cancelling {target}.")
        return
    tasks = client.tasks.active_for(message.from_user.id)
    if not tasks:
        await message.reply_text("No active tasks.")
        return
    for t in tasks:
        t.cancel()
    await message.reply_text(f"Cancelling {len(tasks)} task(s).")


@Client.on_message(filters.command("status") & filters.private)
async def cmd_status(client, message):
    if not await _ensure_user(client, message):
        return
    uid = message.from_user.id
    tasks = (client.tasks.all_active() if uid == Config.OWNER_ID
             else client.tasks.active_for(uid))
    if not tasks:
        await message.reply_text("No active tasks.")
        return
    text = "<b>Active tasks</b>\n" + "\n".join(t.status_line() for t in tasks)
    await message.reply_text(text, reply_markup=InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh", callback_data="refresh#all")],
    ]))


@Client.on_callback_query(filters.regex(r"^(?:cancel|status|refresh)\#"))
async def cb_task(client, query):
    kind, _, arg = query.data.partition("#")
    if kind == "cancel":
        task = client.tasks.get(arg)
        if task is None:
            await query.answer("Task not found", show_alert=True)
            return
        await query.answer("Cancelling…")
        task.cancel()
    elif kind == "status":
        task = client.tasks.get(arg)
        if task is None:
            await query.answer("Task not found", show_alert=True)
            return
        await query.answer("")
        await query.message.edit_text(task.snapshot(),
                                       reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("✖️ Cancel", callback_data=f"cancel#{arg}")],
        ]))
    elif kind == "refresh":
        uid = query.from_user.id
        tasks = (client.tasks.all_active() if uid == Config.OWNER_ID
                 else client.tasks.active_for(uid))
        if not tasks:
            await query.answer("No active tasks", show_alert=True)
            return
        text = "<b>Active tasks</b>\n" + "\n".join(t.status_line() for t in tasks)
        try:
            await query.message.edit_text(text, reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔄 Refresh", callback_data="refresh#all")],
            ]))
        except Exception:  # noqa: BLE001
            pass
        await query.answer("Refreshed")


@Client.on_callback_query(filters.regex(r"^panel#"))
async def cb_panel(client, query):
    action = query.data.split("#", 1)[1]
    await query.answer()
    if action == "help":
        await query.message.reply_text(HELP_TEXT, disable_web_page_preview=True)
    elif action == "supported":
        await query.message.reply_text(SUPPORTED_TEXT, disable_web_page_preview=True)
