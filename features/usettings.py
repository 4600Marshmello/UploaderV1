# UploadV3/plugins/usettings.py
import urllib.request
from pathlib import Path

from pyrogram import Client, filters

from core.config import Config


def _thumb_dir() -> Path:
    d = Path(Config.DOWNLOAD_DIR) / "thumbs"
    d.mkdir(parents=True, exist_ok=True)
    return d


@Client.on_message(filters.command("usettings") & filters.private)
async def cmd_usettings(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    await client.db.add_user(message.from_user.id)
    from plugins.setting import _settings_text, _settings_menu  # avoid circular import at module load
    settings = await client.db.get_user_settings(message.from_user.id)
    await message.reply_text(
        _settings_text(settings, message.from_user.id, client),
        reply_markup=_settings_menu(message.from_user.id, settings, client),
        disable_web_page_preview=True,
    )


@Client.on_message(filters.command("setthumb") & filters.private)
async def cmd_setthumb(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    reply = message.reply_to_message
    if reply is None or not (reply.photo or (reply.document and (reply.document.mime_type or "").startswith("image/"))):
        await message.reply_text("Reply to a photo or image document with /setthumb.")
        return
    tmp = _thumb_dir() / f"thumb_{message.from_user.id}.jpg"
    if reply.photo:
        await reply.download(file_name=str(tmp))
    else:
        await reply.download(file_name=str(tmp))
    await client.db.set_user_setting(message.from_user.id, "thumbnail", str(tmp))
    await message.reply_text("Thumbnail set.")


@Client.on_message(filters.command("delthumb") & filters.private)
async def cmd_delthumb(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    await client.db.set_user_setting(message.from_user.id, "thumbnail", None)
    await message.reply_text("Thumbnail deleted.")


@Client.on_message(filters.command("viewthumb") & filters.private)
async def cmd_viewthumb(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    settings = await client.db.get_user_settings(message.from_user.id)
    thumb = settings.get("thumbnail")
    if not thumb or not Path(str(thumb)).exists():
        await message.reply_text("No thumbnail set.")
        return
    await message.reply_photo(str(thumb), caption="Current thumbnail")


@Client.on_message(filters.command("setcaption") & filters.private)
async def cmd_setcaption(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.reply_text(
            "Usage: /setcaption <text>\n"
            "Placeholders: {name}, {size}"
        )
        return
    await client.db.set_user_setting(message.from_user.id, "caption", parts[1].strip())
    await message.reply_text("Caption saved. Placeholders {name} and {size} are supported.")


@Client.on_message(filters.command("delcaption") & filters.private)
async def cmd_delcaption(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    await client.db.set_user_setting(message.from_user.id, "caption", "")
    await message.reply_text("Caption deleted.")


@Client.on_message(filters.command("seecaption") & filters.private)
async def cmd_seecaption(client, message):
    if await client.db.is_banned(message.from_user.id):
        return
    settings = await client.db.get_user_settings(message.from_user.id)
    cap = settings.get("caption") or ""
    if not cap:
        await message.reply_text("No caption set.")
        return
    await message.reply_text(f"Current caption:\n\n{cap}")
