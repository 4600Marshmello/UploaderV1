# UploadV3/plugins/setting.py
"""Merged plugin: SETTINGS + /grab + /rss + /jdleech.

Originally spread across plugins/{setting,grab,rss,jd}.py; merged into one
file per the Task B refactor. Public helpers `_settings_text` and
`_settings_menu` remain exported under their original names so
plugins/usettings.py (unchanged) can keep importing them.

Sections (in Pyrogram registration order):
    SETTINGS   — /settings command + usettings#* callback + shared helpers
    /grab      — page scan → grabpick#* / graball#* callbacks
    /rss       — owner-only feed registry (add/remove/list/pause/resume/
                 interval/filter)
    /jdleech   — JDownloader hand-off

All handler groups stay on the default (0). All patterns are disjoint;
no callback_data collision, no duplicate handler.

PLUGIN_MANIFEST lists every command this file exposes so /plugins can
show the merge transparently.
"""
from __future__ import annotations

import asyncio
import html
from urllib.parse import urlparse

from pyrogram import Client, filters
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from core.config import Config
from handlers.handler import leech_with_jd     # moved from handlers.jd (Task A)
from handlers.resolver import scrape           # was resolvers.scraper.scrape


# =====================================================================
# ============================== MANIFEST =============================
# =====================================================================
PLUGIN_MANIFEST = {
    "name": "setting",
    "version": "1.0.0",
    "description": "Settings panel, page grabber, RSS registry, JD bridge",
    "commands": ["/settings", "/grab", "/rss", "/jdleech"],
    "callbacks": ["usettings#*", "grabpick#*", "graball#*"],
    "settings": ["send_as_photo", "caption", "thumbnail"],
}


# =====================================================================
# ============================== SETTINGS =============================
# =====================================================================


def _settings_text(settings: dict, user_id: int, bot) -> str:
    photo = "ON" if settings["send_as_photo"] else "OFF"
    cap = settings.get("caption") or "—"
    thumb = "set" if settings.get("thumbnail") else "—"
    limit = "4 GB" if (user_id == getattr(bot, "id", 0) is False and False) else (
        "4 GB" if getattr(bot, "user_premium", False) else "2 GB"
    )
    return (
        "<b>Your settings</b>\n"
        f"Send images as photo: <b>{photo}</b>\n"
        f"Custom caption: <code>{cap}</code>\n"
        f"Custom thumbnail: <b>{thumb}</b>\n"
        f"Upload limit: <b>{limit}</b>\n\n"
        "Full panel: /usettings"
    )


def _settings_menu(user_id: int, settings: dict, bot) -> InlineKeyboardMarkup:
    photo = "✅ ON" if settings["send_as_photo"] else "❌ OFF"
    rows = [
        [InlineKeyboardButton(f"Photo mode: {photo}",
                              callback_data="usettings#toggle_photo")],
        [InlineKeyboardButton("🖼 Set thumbnail", callback_data="usettings#thumb_hint"),
         InlineKeyboardButton("👁 View", callback_data="usettings#view_thumb")],
        [InlineKeyboardButton("🗑 Delete thumbnail", callback_data="usettings#del_thumb")],
        [InlineKeyboardButton("✏️ Set caption", callback_data="usettings#cap_hint"),
         InlineKeyboardButton("👁 See caption", callback_data="usettings#see_cap")],
        [InlineKeyboardButton("🗑 Delete caption", callback_data="usettings#del_cap")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="usettings#refresh")],
    ]
    return InlineKeyboardMarkup(rows)


@Client.on_message(filters.command("settings") & filters.private)
async def cmd_settings(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    await client.db.add_user(message.from_user.id)
    settings = await client.db.get_user_settings(message.from_user.id)
    await message.reply_text(
        _settings_text(settings, message.from_user.id, client),
        reply_markup=_settings_menu(message.from_user.id, settings, client),
        disable_web_page_preview=True,
    )


@Client.on_callback_query(filters.regex(r"^usettings#"))
async def cb_usettings(client, query):
    action = query.data.split("#", 1)[1]
    user_id = query.from_user.id
    settings = await client.db.get_user_settings(user_id)

    if action == "toggle_photo":
        settings["send_as_photo"] = not settings["send_as_photo"]
        await client.db.set_user_setting(
            user_id, "send_as_photo", settings["send_as_photo"])
        await query.answer("Photo mode updated.")
    elif action == "refresh":
        await query.answer("Refreshed.")
    elif action == "thumb_hint":
        await query.answer("Reply to a photo with /setthumb", show_alert=True)
    elif action == "view_thumb":
        thumb = settings.get("thumbnail")
        if thumb:
            try:
                await client.send_photo(
                    query.message.chat.id, thumb, caption="Current thumbnail")
            except Exception:  # noqa: BLE001
                await query.answer("Thumbnail file is missing.", show_alert=True)
        else:
            await query.answer("No thumbnail set.", show_alert=True)
    elif action == "del_thumb":
        await client.db.set_user_setting(user_id, "thumbnail", None)
        await query.answer("Thumbnail deleted.")
    elif action == "cap_hint":
        await query.answer("Reply with /setcaption <text>", show_alert=True)
    elif action == "see_cap":
        cap = settings.get("caption")
        if cap:
            await query.answer("Caption is shown in the panel.", show_alert=True)
        else:
            await query.answer("No caption set.", show_alert=True)
    elif action == "del_cap":
        await client.db.set_user_setting(user_id, "caption", "")
        await query.answer("Caption deleted.")
    else:
        await query.answer()

    settings = await client.db.get_user_settings(user_id)
    try:
        await query.message.edit_text(
            _settings_text(settings, user_id, client),
            reply_markup=_settings_menu(user_id, settings, client),
            disable_web_page_preview=True,
        )
    except Exception:  # noqa: BLE001
        pass


# =====================================================================
# ============================== /grab ================================
# =====================================================================


MAX_SHOWN = 30


@Client.on_message(filters.command("grab") & filters.private)
async def cmd_grab(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].startswith(("http://", "https://")):
        await message.reply_text("Usage: /grab <page-url>")
        return
    url = parts[1].strip()
    settings = await client.db.get_user_settings(message.from_user.id)
    host = (urlparse(url).hostname or "").lower()
    headers = settings.get("headers", {}).get(host, {})
    cookies = settings.get("cookies", {}).get(host)
    status = await message.reply_text("Scanning…")
    try:
        links = await scrape(url, extra_headers=headers, cookies=cookies)
    except Exception as exc:  # noqa: BLE001
        await status.edit_text(f"Scan failed: {exc}")
        return
    if not links:
        await status.edit_text(
            "No downloadable media found on the page. Try /jdleech or send the "
            "exact media URL.")
        return
    links = links[:MAX_SHOWN]
    rows = []
    for i, link in enumerate(links):
        label = link.split("?")[0].rsplit("/", 1)[-1] or link
        label = html.escape(label[:40])
        rows.append([InlineKeyboardButton(label, callback_data=f"grabpick#{i}")])
    rows.append([InlineKeyboardButton("🎯 Leech all",
                                       callback_data=f"graball#{message.id}")])
    client.grab_cache = getattr(client, "grab_cache", {})
    client.grab_cache[message.id] = links
    await status.edit_text(
        f"Found <b>{len(links)}</b> candidate links:",
        reply_markup=InlineKeyboardMarkup(rows),
    )


@Client.on_callback_query(filters.regex(r"^grabpick#"))
async def cb_grabpick(client, query):
    idx = int(query.data.split("#", 1)[1])
    cache = getattr(client, "grab_cache", {}).get(query.message.id) or []
    if idx >= len(cache):
        await query.answer("Link expired", show_alert=True)
        return
    await query.answer()
    link = cache[idx]
    await _start_leech(client, query.from_user.id, query.message.chat.id, link)


@Client.on_callback_query(filters.regex(r"^graball#"))
async def cb_graball(client, query):
    msg_id = int(query.data.split("#", 1)[1])
    cache = getattr(client, "grab_cache", {}).get(msg_id) or []
    await query.answer(f"Queueing {len(cache)}")
    for link in cache:
        await _start_leech(client, query.from_user.id, query.message.chat.id, link)


async def _start_leech(client, user_id: int, chat_id: int, link: str) -> None:
    task = await client.tasks.create(
        user_id, chat_id, None, {"type": "http", "url": link})
    asyncio.create_task(task.run())


# =====================================================================
# ============================== /rss ================================
# =====================================================================


def _is_owner(uid):
    return uid == Config.OWNER_ID


@Client.on_message(filters.command("rss") & filters.private)
async def cmd_rss(client, message):
    if not _is_owner(message.from_user.id):
        await message.reply_text("Owner only.")
        return
    args = (message.text or "").split()[1:]
    if not args:
        await _list(client, message)
        return
    op = args[0].lower()
    try:
        if op == "add":
            if len(args) < 3:
                raise ValueError("Usage: /rss add <url> <dest_chat_id>")
            url = args[1]
            dest = int(args[2])
            interval = int(args[3]) if len(args) > 3 else 900
            await client.db.rss_add(url, dest, interval=interval)
            await message.reply_text(f"Added: {url} → {dest} (every {interval}s)")
        elif op == "remove":
            await client.db.rss_remove(args[1])
            await message.reply_text(f"Removed: {args[1]}")
        elif op == "list":
            await _list(client, message)
        elif op == "pause":
            await client.db.rss_pause(args[1], True)
            await message.reply_text(f"Paused: {args[1]}")
        elif op == "resume":
            await client.db.rss_pause(args[1], False)
            await message.reply_text(f"Resumed: {args[1]}")
        elif op == "interval":
            if len(args) < 3:
                raise ValueError("Usage: /rss interval <url> <seconds>")
            feeds = await client.db.rss_list()
            target = next((f for f in feeds if f["feed_url"] == args[1]), None)
            if target is None:
                await message.reply_text("Feed not found.")
                return
            target["interval"] = int(args[2])
            await client.db.rss_add(
                target["feed_url"], target["dest_chat"],
                interval=int(args[2]),
                include=target.get("include"),
                exclude=target.get("exclude"))
            await message.reply_text(f"Interval set: {args[1]} → {args[2]}s")
        elif op == "filter":
            if len(args) < 4:
                raise ValueError("Usage: /rss filter <url> include|exclude <regex>")
            feeds = await client.db.rss_list()
            target = next((f for f in feeds if f["feed_url"] == args[1]), None)
            if target is None:
                await message.reply_text("Feed not found.")
                return
            key = f"{op_key}s" if (op_key := args[2].lower().rstrip("s")) else "include"
            bucket = list(target.get(key) or [])
            bucket.append(args[3])
            await client.db.rss_add(
                target["feed_url"], target["dest_chat"],
                interval=int(target.get("interval", 900)),
                include=bucket if key == "include" else target.get("include"),
                exclude=bucket if key == "exclude" else target.get("exclude"))
            await message.reply_text(f"Filter added: {args[2]} {args[3]}")
        else:
            await _list(client, message)
    except Exception as exc:  # noqa: BLE001
        await message.reply_text(f"RSS error: {exc}")


async def _list(client, message):
    feeds = await client.db.rss_list()
    if not feeds:
        await message.reply_text("No feeds configured. /rss add <url> <chat_id>")
        return
    lines = ["<b>RSS feeds</b>"]
    for f in feeds:
        state = "⏸" if f.get("paused") else "▶️"
        lines.append(f"{state} <code>{f['feed_url']}</code> → {f['dest_chat']} "
                     f"({f.get('interval', 900)}s)")
    await message.reply_text("\n".join(lines), disable_web_page_preview=True)


# =====================================================================
# ============================ /jdleech ==============================
# =====================================================================


@Client.on_message(filters.command("jdleech") & filters.private)
async def cmd_jdleech(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    if not (Config.JD_EMAIL and Config.JD_PASS and Config.JD_DEVICE):
        await message.reply_text(
            "JDownloader is not configured on this bot (JD_EMAIL / JD_PASS / "
            "JD_DEVICE).")
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text("Usage: /jdleech <link>")
        return
    link = parts[1].strip()
    status = await message.reply_text(f"Handing off to JDownloader: {link}")
    task = await client.tasks.create(
        message.from_user.id, message.chat.id, message.id,
        {"type": "http", "url": link})
    asyncio.create_task(task.run())
    try:
        await leech_with_jd(client, link, message.chat.id, task)
        await status.edit_text("JDownloader pipeline complete.")
    except Exception as exc:  # noqa: BLE001
        await status.edit_text(f"JDownloader failed: {exc}")
