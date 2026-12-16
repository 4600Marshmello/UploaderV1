# UploadV3/plugins/bsetting.py
from pyrogram import Client, filters
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from core.config import Config


def _text(s: dict, client) -> str:
    maint = "ON" if s["maintenance"] else "OFF"
    auto = "ON" if s["auto_unzip"] else "OFF"
    helper = "ON" if s["helper_enabled"] else "OFF"
    show_helper = bool(Config.HELPER_TOKENS)
    lines = [
        "<b>Bot settings</b>",
        f"Maintenance: <b>{maint}</b>",
        f"Auto-unzip on leech: <b>{auto}</b>",
    ]
    if show_helper:
        lines.append(f"Hyper-DL: <b>{helper}</b> "
                     f"(helpers online: {getattr(client, 'helpers', []) and len(client.helpers)})")
    lines.append(f"Active upload limit: <b>{client.max_file_size // (1024*1024)} MiB</b>")
    return "\n".join(lines)


def _menu(s: dict) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(f"Maintenance: {'✅' if s['maintenance'] else '❌'}",
                               callback_data="bset#maint")],
        [InlineKeyboardButton(f"Auto-unzip: {'✅' if s['auto_unzip'] else '❌'}",
                               callback_data="bset#auto")],
    ]
    if Config.HELPER_TOKENS:
        rows.append([InlineKeyboardButton(
            f"Hyper-DL: {'✅' if s['helper_enabled'] else '❌'}",
            callback_data="bset#helper")])
        rows.append([InlineKeyboardButton("🔍 Helper status",
                                           callback_data="bset#hstatus")])
    rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="bset#refresh")])
    return InlineKeyboardMarkup(rows)


@Client.on_message(filters.command("bsettings") & filters.user(Config.OWNER_ID))
async def cmd_bsettings(client, message):
    s = await client.db.get_bot_settings()
    await message.reply_text(_text(s, client), reply_markup=_menu(s))


@Client.on_callback_query(filters.regex(r"^bset#") & filters.user(Config.OWNER_ID))
async def cb_bset(client, query):
    action = query.data.split("#", 1)[1]
    s = await client.db.get_bot_settings()
    if action == "maint":
        await client.db.set_bot_setting("maintenance", not s["maintenance"])
    elif action == "auto":
        await client.db.set_bot_setting("auto_unzip", not s["auto_unzip"])
    elif action == "helper":
        await client.db.set_bot_setting("helper_enabled", not s["helper_enabled"])
    elif action == "hstatus":
        helpers = getattr(client, "helpers", [])
        lines = ["<b>Helper status</b>"]
        for i, hb in enumerate(helpers):
            try:
                me = await hb.get_me()
                lines.append(f"#{i} @{me.username} — online")
            except Exception as exc:  # noqa: BLE001
                lines.append(f"#{i} — dead ({exc})")
        if not helpers:
            lines.append("No helpers online.")
        await query.answer()
        await query.message.reply_text("\n".join(lines))
        return
    s = await client.db.get_bot_settings()
    try:
        await query.message.edit_text(_text(s, client), reply_markup=_menu(s))
    except Exception:  # noqa: BLE001
        pass
    await query.answer("Updated.")
