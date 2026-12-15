import asyncio
import logging
import os

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import Forbidden, NetworkError, RetryAfter, TimedOut
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

import supabase_client as db
from audio_processor import (
    COMPRESS_BITRATE,
    FloodControlError,
    compress_audio_with_progress,
    copy_local_file,
    download_with_progress,
    get_audio_info,
    get_duration_seconds,
    human_size,
    make_compress_progress_reporter,
    make_progress_reporter,
    remove_cover_art_tag,
    resolve_local_file_path,
    set_artist_tag,
    upload_with_progress,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BOT_TOKEN = os.environ.get("BOT_TOKEN")

# Who's allowed to send /restart - unset means nobody, so the command stays
# off rather than letting any chat restart the bot for everyone.
_owner_id_raw = os.environ.get("OWNER_TELEGRAM_ID")
OWNER_TELEGRAM_ID = int(_owner_id_raw) if _owner_id_raw else None

AUDIO_TEMP_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tmp")
os.makedirs(AUDIO_TEMP_DIR, exist_ok=True)

# Written right before the process exits for /restart, read back on the next
# startup so the "restarted" reply survives the restart itself - the chat_id
# has to live on disk since nothing in memory does.
RESTART_FLAG_PATH = os.path.join(AUDIO_TEMP_DIR, ".pending_restart")

# Set once the Local Bot API Server (docker-compose.yml) is running - lifts
# the 20MB download / 50MB upload caps the cloud API enforces. LOCAL_BOT_API_DATA_DIR
# is the same ./bot-api-data folder as seen from the host (the docker-compose
# bind mount), used to read downloaded files straight off disk.
LOCAL_BOT_API_URL = os.environ.get("LOCAL_BOT_API_URL")  # e.g. http://localhost:8081
LOCAL_BOT_API_DATA_DIR = os.environ.get(
    "LOCAL_BOT_API_DATA_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "bot-api-data"),
)
TELEGRAM_API_BASE_URL = LOCAL_BOT_API_URL or "https://api.telegram.org"

# Tracks each user's in-progress audio jobs so /cancel can actually reach
# them. Audio processing runs as its own asyncio task (not awaited inline by
# the message handler) specifically so /cancel - and every other button or
# command - keeps responding instantly instead of queueing behind it.
ACTIVE_TASKS: dict[int, list[asyncio.Task]] = {}

# Compression (ffmpeg) is CPU-bound and much heavier per job than a plain
# artist/caption/cover-art edit, so a compressing job gets its own, smaller
# pool instead of sharing one cap with lightweight jobs - otherwise a burst
# of compression jobs could starve out quick artist-only edits, or vice
# versa, several heavy compressions could pile onto the same CPU at once.
# Which pool a job uses is decided from its settings before it joins either
# queue (see _process_audio) - a job can't move pools mid-flight.
MAX_CONCURRENT_JOBS_COMPRESS = 10
PROCESSING_SEMAPHORE_COMPRESS = asyncio.Semaphore(MAX_CONCURRENT_JOBS_COMPRESS)
DOWNLOAD_LOCK_COMPRESS = asyncio.Semaphore(1)

MAX_CONCURRENT_JOBS_PLAIN = 20
PROCESSING_SEMAPHORE_PLAIN = asyncio.Semaphore(MAX_CONCURRENT_JOBS_PLAIN)
# One transfer at a time, same as the compress pool - several at once just
# split the one real uplink/downlink between them, so each one gets less of
# it instead of the whole file moving at full speed before the next starts.
DOWNLOAD_LOCK_PLAIN = asyncio.Semaphore(1)

# ffmpeg (compression) and sendAudio (uploading) both max out the single CPU
# this container has (cpus: 1 in docker-compose.yml) - with separate locks,
# one file's ffmpeg encode could run at the same time as another file's
# upload, and the encode eating the one core starved the upload of the CPU
# time it needed to push bytes, dragging it down to a crawl until the encode
# finished. Sharing one lock across compression and both upload pools means
# only one of those three ever runs at a time, so whichever one is active
# gets the whole core to itself.
CPU_LOCK = asyncio.Semaphore(1)
COMPRESS_LOCK = CPU_LOCK
UPLOAD_LOCK_COMPRESS = CPU_LOCK
UPLOAD_LOCK_PLAIN = CPU_LOCK

# Kept as aliases for the audio-info reader below, which never compresses
# and never uploads - it always behaves like a plain (non-compressing) job.
PROCESSING_SEMAPHORE = PROCESSING_SEMAPHORE_PLAIN
DOWNLOAD_LOCK = DOWNLOAD_LOCK_PLAIN
UPLOAD_LOCK = UPLOAD_LOCK_PLAIN


# A batch upload (e.g. 20 files at once) starts that many jobs' "Starting..."
# and "Queued..." messages in the same chat almost simultaneously - well past
# Telegram's per-chat flood-control threshold, which otherwise aborted the job
# outright (RetryAfter bubbling straight out of reply_text/edit_text). This
# waits out the exact delay Telegram reports and tries again, a few times,
# instead of treating a rate limit as a hard failure. Not used for the
# progress-reporter edits in audio_processor.py - those already throttle to
# ~1/sec and swallow failures, so a flood hit there just skips one frame.
async def _call_with_retry(coro_func, max_retries: int = 5):
    for attempt in range(max_retries):
        try:
            return await coro_func()
        except RetryAfter as err:
            if attempt == max_retries - 1:
                raise
            await asyncio.sleep(err.retry_after + 0.5)


def _register_task(telegram_id: int, task: asyncio.Task) -> None:
    ACTIVE_TASKS.setdefault(telegram_id, []).append(task)

    def _cleanup(_task: asyncio.Task) -> None:
        tasks = ACTIVE_TASKS.get(telegram_id)
        if tasks and _task in tasks:
            tasks.remove(_task)
        if not tasks:
            ACTIVE_TASKS.pop(telegram_id, None)

    task.add_done_callback(_cleanup)

WELCOME_TEXT = (
    "Hey {name} \U0001F44B\n\n"
    "Welcome to your all-in-one audio bot — edit, fast, reliable.\n\n"
    "Select a tool to get started:\n\n"
    "✅ Audio Tools and Audio Info are ready to use.\n"
    "\U0001F534 Everything in red below is still coming soon."
)

# Menus with no real functionality yet - tapping them from a parent menu just
# pops a "Coming soon" toast instead of navigating in, and any button that
# links to one of them is styled red as a visual heads-up.
NOT_READY_MENUS = {
    "branding_tools",
}

# Each menu: text shown when the menu is open, and its buttons as rows of
# (label, callback_data). "action" leaves have no functionality wired up yet
# - they just acknowledge the tap until their real behaviour is added.
MENUS = {
    "main": {
        "text": WELCOME_TEXT,
        "rows": [
            [("Audio Tools", "menu:audio_tools"), ("Branding Tools", "menu:branding_tools")],
            [("Overall Settings", "menu:overall_settings"), ("Audio Info", "menu:audio_info")],
            [("\U0001F4CB Get Current Defaults", "action:get_defaults")],
        ],
    },
    "audio_tools": {
        "text": (
            "\U0001F3A7 Audio Tools\n\n"
            "• Set Artist — every file gets this artist tag (persists until changed)\n"
            "• Remove Artist — strip the artist tag\n"
            "• Set Caption — every file gets this caption (persists until changed)\n"
            "• Remove Caption — strip the caption"
        ),
        "rows": [
            [("Set Artist", "action:set_artist"), ("Remove Artist", "action:remove_artist")],
            [("Set Caption", "action:set_caption"), ("Remove Caption", "action:remove_caption")],
            [("⬅️ Back", "menu:main")],
        ],
    },
    "branding_tools": {
        "text": "\U0001F3F7️ Branding Tools\n\nChoose a branding action:",
        "rows": [
            [("Add Voice Tag", "action:add_voice_tag"), ("Remove Voice Tag", "action:remove_voice_tag")],
            [("Add Intro", "action:add_intro"), ("Remove Intro", "action:remove_intro")],
            [("Add Outro", "action:add_outro"), ("Remove Outro", "action:remove_outro")],
            [("⬅️ Back", "menu:main")],
        ],
    },
    "overall_settings": {
        "text": (
            "⚙️ Overall Settings\n\n"
            "Master switches for every tool - turn a tool off here and it's "
            "skipped during processing even if it has a value set, without "
            "losing that value."
        ),
        "rows": [],  # built dynamically - see build_overall_settings_markup
    },
    "audio_info": {
        "text": "ℹ️ Audio Info\n\nShows details about a file you send.",
        "rows": [
            [("⬅️ Back", "menu:main")],
        ],
    },
}


# Action buttons that need a follow-up text message before they can be
# saved. Each maps to the prompt shown while we wait for that message.
AWAITING_PROMPTS = {
    "set_artist": "Send the artist name to tag every file with.",
    "set_caption": "Send the caption to use for every file.",
}

# audio_info is fulfilled by an audio message (on_audio_message), not text -
# keeps on_text from clearing that awaiting state if a stray text reply
# arrives while an audio file was actually expected.
TEXT_AWAITING_KEYS = {"set_artist", "set_caption"}

CANCEL_MARKUP = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Cancel", callback_data="cancel_awaiting")]])

# Bot API 9.4 (Feb 2026) added real button colors (requires PTB >= 22.7);
# older Telegram clients just show the default color. Set Artist/Set Caption
# track their field's state (blue when unset, green once set); the Remove
# buttons are always red since they're a destructive action regardless of
# current state.
STATUS_STYLE = {
    "unset": None,
    "set": "success",
    "removed": None,
}


def build_markup(menu_key: str, name: str = "") -> tuple[str, InlineKeyboardMarkup]:
    menu = MENUS[menu_key]
    text = menu["text"].format(name=name) if menu_key == "main" else menu["text"]
    keyboard = []
    for row in menu["rows"]:
        btn_row = []
        for label, data in row:
            target = data.split(":", 1)[1] if data.startswith("menu:") else None
            if target is None:
                style = None
            else:
                style = "danger" if target in NOT_READY_MENUS else "primary"
            btn_row.append(InlineKeyboardButton(label, callback_data=data, style=style))
        keyboard.append(btn_row)
    return text, InlineKeyboardMarkup(keyboard)


async def build_audio_tools_markup(telegram_id: int) -> tuple[str, InlineKeyboardMarkup]:
    settings = await db.get_audio_settings(telegram_id)
    set_artist_style = STATUS_STYLE.get(settings.get("artist_status", "unset"))
    set_caption_style = STATUS_STYLE.get(settings.get("caption_status", "unset"))
    text = MENUS["audio_tools"]["text"]
    keyboard = [
        [
            InlineKeyboardButton("\U0001F3A4 Set Artist", callback_data="action:set_artist", style=set_artist_style),
            InlineKeyboardButton("❌ Remove Artist", callback_data="action:remove_artist", style="danger"),
        ],
        [
            InlineKeyboardButton("\U0001F4DD Set Caption", callback_data="action:set_caption", style=set_caption_style),
            InlineKeyboardButton("❌ Remove Caption", callback_data="action:remove_caption", style="danger"),
        ],
        [InlineKeyboardButton("⬅️ Back", callback_data="menu:main")],
    ]
    return text, InlineKeyboardMarkup(keyboard)


TOGGLE_FIELDS = {
    "artist_enabled": "\U0001F3A4 Artist",
    "caption_enabled": "\U0001F4DD Caption",
    "compression_enabled": "\U0001F5DC️ Compression",
    "remove_cover_enabled": "\U0001F5BC️ Remove Cover",
}


async def build_overall_settings_markup(telegram_id: int) -> tuple[str, InlineKeyboardMarkup]:
    settings = await db.get_audio_settings(telegram_id)
    keyboard = []
    for field, label in TOGGLE_FIELDS.items():
        on = bool(settings.get(field))
        keyboard.append([InlineKeyboardButton(
            f"{label}: {'ON' if on else 'OFF'}",
            callback_data=f"toggle:{field}",
            style="success" if on else "danger",
        )])
    keyboard.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:main")])
    return MENUS["overall_settings"]["text"], InlineKeyboardMarkup(keyboard)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    full_name = " ".join(filter(None, [user.first_name, user.last_name])) or user.first_name or "there"
    await db.upsert_user(user.id, user.username, full_name)

    text, markup = build_markup("main", name=user.first_name or user.username or "there")
    await update.message.reply_text(text, reply_markup=markup)


async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    data = query.data or ""

    if data == "cancel_awaiting":
        context.user_data.pop("awaiting", None)
        await query.answer("Cancelled")
        await query.message.delete()
        return

    if data.startswith("menu:"):
        menu_key = data.split(":", 1)[1]
        if menu_key in NOT_READY_MENUS:
            await query.answer("Coming soon", show_alert=True)
            return
        if menu_key == "audio_info":
            # Sent as a new message (not an edit) for the same reason as the
            # action prompts below - the main menu stays right there to
            # return to, instead of needing /start again.
            context.user_data["awaiting"] = "audio_info"
            await query.answer()
            prompt_msg = await context.bot.send_message(
                chat_id=query.message.chat_id,
                text="ℹ️ Upload an audio file to get its information.",
                reply_markup=CANCEL_MARKUP,
            )
            context.user_data["awaiting_prompt_message_id"] = prompt_msg.message_id
            return
        if menu_key == "audio_tools":
            text, markup = await build_audio_tools_markup(update.effective_user.id)
        elif menu_key == "overall_settings":
            text, markup = await build_overall_settings_markup(update.effective_user.id)
        else:
            name = update.effective_user.first_name or update.effective_user.username or "there"
            text, markup = build_markup(menu_key, name=name)
        await query.answer()
        await query.edit_message_text(text, reply_markup=markup)
        return

    if data.startswith("toggle:"):
        field = data.split(":", 1)[1]
        telegram_id = update.effective_user.id
        settings = await db.get_audio_settings(telegram_id)
        new_value = not bool(settings.get(field))
        await db.upsert_audio_settings(telegram_id, **{field: new_value})
        await query.answer(f"{TOGGLE_FIELDS[field]} turned {'ON' if new_value else 'OFF'}")
        text, markup = await build_overall_settings_markup(telegram_id)
        await query.edit_message_text(text, reply_markup=markup)
        return

    if data.startswith("action:"):
        action = data.split(":", 1)[1]
        telegram_id = update.effective_user.id

        if action in AWAITING_PROMPTS:
            context.user_data["awaiting"] = action
            await query.answer()
            # Send the prompt as a new message rather than editing the menu
            # away - the Audio Tools menu (with its own Back button) stays
            # right there instead of needing /start to get back to it.
            prompt_msg = await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=AWAITING_PROMPTS[action],
                reply_markup=CANCEL_MARKUP,
            )
            context.user_data["awaiting_prompt_message_id"] = prompt_msg.message_id
            return

        if action == "remove_artist":
            await db.upsert_audio_settings(telegram_id, artist=None, artist_status="removed")
            await query.answer("Artist tag removed.", show_alert=True)
            text, markup = await build_audio_tools_markup(telegram_id)
            await query.edit_message_text(text, reply_markup=markup)
            return

        if action == "remove_caption":
            await db.upsert_audio_settings(telegram_id, caption=None, caption_status="removed")
            await query.answer("Caption removed.", show_alert=True)
            text, markup = await build_audio_tools_markup(telegram_id)
            await query.edit_message_text(text, reply_markup=markup)
            return

        if action == "get_defaults":
            settings = await db.get_audio_settings(telegram_id)
            artist_value = settings.get("artist") if settings.get("artist_status") == "set" else "Not set"
            caption_value = settings.get("caption") if settings.get("caption_status") == "set" else "Not set"
            lines = [
                "\U0001F4CB Current Defaults",
                "",
                f"\U0001F3A4 Artist: {artist_value} ({'Enabled' if settings.get('artist_enabled') else 'Disabled'})",
                f"\U0001F4DD Caption: {caption_value} ({'Enabled' if settings.get('caption_enabled') else 'Disabled'})",
                f"\U0001F5DC️ Compression: {'Enabled' if settings.get('compression_enabled') else 'Disabled'}",
                f"\U0001F5BC️ Remove Cover Image: {'Enabled' if settings.get('remove_cover_enabled') else 'Disabled'}",
            ]
            await query.answer()
            await context.bot.send_message(chat_id=query.message.chat_id, text="\n".join(lines))
            return

        # Every other action's functionality is added later - for now just
        # acknowledge the tap so the button doesn't look stuck.
        await query.answer("Coming soon", show_alert=False)
        return

    await query.answer()


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    awaiting = context.user_data.get("awaiting")
    # Only clear the awaiting state for prompts this handler can actually
    # fulfill - audio_info is waiting on an audio message (on_audio_message),
    # and a stray text reply shouldn't cancel that wait out from under it.
    if awaiting not in TEXT_AWAITING_KEYS:
        return

    context.user_data.pop("awaiting", None)
    prompt_message_id = context.user_data.pop("awaiting_prompt_message_id", None)
    if prompt_message_id:
        try:
            await context.bot.delete_message(chat_id=update.effective_chat.id, message_id=prompt_message_id)
        except Exception:
            pass  # already gone, or too old to delete - not worth failing the save over.

    telegram_id = update.effective_user.id
    text = (update.message.text or "").strip()

    if awaiting == "set_artist":
        await db.upsert_audio_settings(telegram_id, artist=text, artist_status="set")
        confirmation = f"Artist set to “{text}” — it'll tag every file until you change it."
    elif awaiting == "set_caption":
        await db.upsert_audio_settings(telegram_id, caption=text, caption_status="set")
        confirmation = f"Caption set to “{text}” — it'll be used for every file until you change it."
    else:
        return

    await update.message.reply_text(confirmation)
    text, markup = await build_audio_tools_markup(telegram_id)
    await update.message.reply_text(text, reply_markup=markup)


# Telegram's cloud Bot API refuses to let a bot download (getFile) anything
# over 20 MB, regardless of the upload-side 50 MB limit - this is a
# Telegram-side wall, not something fixable by retrying or chunking smarter.
# Lifted once LOCAL_BOT_API_URL points at a running Local Bot API Server.
MAX_DOWNLOADABLE_SIZE = (2000 * 1024 * 1024) if LOCAL_BOT_API_URL else (20 * 1024 * 1024)

# Above this, a file is compressed regardless of the person's compression
# toggle - a file this big is almost always too heavy to leave untouched,
# and below it there's nothing worth losing quality over.
AUTO_COMPRESS_THRESHOLD = 20 * 1024 * 1024


async def on_audio_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Any audio sent or forwarded to the bot is processed automatically -
    no command needed. Hands off to a tracked background task immediately
    instead of awaiting the whole job here, so this handler returns right
    away and /cancel (or any other button/command) isn't stuck waiting
    behind a multi-minute download+upload."""
    message = update.message
    media = message.audio or message.document
    if not media:
        return

    telegram_id = update.effective_user.id
    file_name = media.file_name or "audio.mp3"
    if media.file_size and media.file_size > MAX_DOWNLOADABLE_SIZE:
        await message.reply_text(
            f"\U0001F3A7 {file_name}\n"
            f"❌ This file is {human_size(media.file_size)}, but the bot can only download files up to "
            f"{human_size(MAX_DOWNLOADABLE_SIZE)} right now - I can't fetch it to process it."
        )
        return

    if context.user_data.get("awaiting") == "audio_info":
        context.user_data.pop("awaiting", None)
        prompt_message_id = context.user_data.pop("awaiting_prompt_message_id", None)
        if prompt_message_id:
            try:
                await context.bot.delete_message(chat_id=update.effective_chat.id, message_id=prompt_message_id)
            except Exception:
                pass
        task = asyncio.create_task(_show_audio_info(update, context, media))
        _register_task(telegram_id, task)
        return

    task = asyncio.create_task(_process_audio(update, context, media, telegram_id))
    _register_task(telegram_id, task)


async def _show_audio_info(update: Update, context: ContextTypes.DEFAULT_TYPE, media) -> None:
    """Read-only - downloads the file (with the same progress display as
    the main pipeline) just to read its tags/stream info, then reports
    that and discards it. Nothing is converted, tagged, or uploaded."""
    message = update.message
    telegram_id = update.effective_user.id
    file_name = media.file_name or "audio.mp3"
    original_size = media.file_size or 0
    local_path = os.path.join(AUDIO_TEMP_DIR, f"{telegram_id}_{media.file_unique_id}_info_{file_name}")
    status = None

    try:
        async with PROCESSING_SEMAPHORE:
            status = await _call_with_retry(lambda: message.reply_text(f"\U0001F3A7 {file_name}\n⏳ Starting..."))

            if DOWNLOAD_LOCK.locked():
                await _call_with_retry(lambda: status.edit_text(f"\U0001F3A7 {file_name}\n⏸️ Queued - waiting for its turn..."))

            async with DOWNLOAD_LOCK:
                tg_file = await context.bot.get_file(media.file_id)
                total = original_size or tg_file.file_size or 0

                local_source = resolve_local_file_path(tg_file.file_path, LOCAL_BOT_API_DATA_DIR)
                if local_source:
                    copy_report = make_progress_reporter(status, file_name, "\U0001F4E5 Fetching (local)...", "\U0001F3A7")
                    await copy_local_file(local_source, local_path, copy_report)
                else:
                    download_report = make_progress_reporter(status, file_name, "⬇️ Downloading...", "\U0001F3A7")
                    await download_with_progress(tg_file.file_path, local_path, total, download_report)

            info = get_audio_info(local_path)
            lines = [
                "ℹ️ Audio Info",
                f"\U0001F4C4 File: {file_name}",
                f"⭐ Format: {info['format_label']} (codec {info['codec']})",
                f"⏱️ Duration: {info['duration']}",
                f"\U0001F4CA Bitrate: {info['bitrate']}",
                f"\U0001F50A Sample rate: {info['sample_rate']} · Channels: {info['channels']}",
                f"\U0001F4E6 File size: {human_size(info['size'])}",
                f"\U0001F3F7️ Title: {info['title']}",
                f"\U0001F3A4 Artist: {info['artist']}",
                f"\U0001F3BC Album: {info['album']}",
                f"\U0001F5BC️ Cover art embedded: {info['cover']}",
                "",
                "Read-only — nothing was converted or changed, and no daily-limit unit was used.",
            ]
            await status.edit_text("\n".join(lines))
    except asyncio.CancelledError:
        try:
            if status:
                await status.edit_text(f"❌ {file_name}\nCancelled.")
        except Exception:
            pass
    except Exception as err:
        logger.exception("Failed to read audio info")
        try:
            if status:
                await status.edit_text(f"❌ Something went wrong: {err}")
            else:
                await message.reply_text(f"❌ {file_name}\nSomething went wrong: {err}")
        except Exception:
            pass
    finally:
        try:
            os.remove(local_path)
        except OSError:
            pass


async def _process_audio(update: Update, context: ContextTypes.DEFAULT_TYPE, media, telegram_id: int) -> None:
    message = update.message
    file_name = media.file_name or "audio.mp3"
    original_size = media.file_size or 0
    local_path = os.path.join(AUDIO_TEMP_DIR, f"{telegram_id}_{media.file_unique_id}_{file_name}")

    # No status message yet - past the active pool's cap, this just waits
    # here for a slot, invisibly, until one of its jobs finishes.
    status = None

    # Fetched up front, before joining either pool below, since which pool
    # a job belongs to (compressing vs. plain) depends on this.
    settings = await db.get_audio_settings(telegram_id)
    # Auto-detected by size, not the person's compression toggle - a file
    # over the threshold gets compressed either way, and one under it is
    # left alone either way.
    compressing = original_size > AUTO_COMPRESS_THRESHOLD
    processing_semaphore = PROCESSING_SEMAPHORE_COMPRESS if compressing else PROCESSING_SEMAPHORE_PLAIN
    download_lock = DOWNLOAD_LOCK_COMPRESS if compressing else DOWNLOAD_LOCK_PLAIN
    upload_lock = UPLOAD_LOCK_COMPRESS if compressing else UPLOAD_LOCK_PLAIN

    try:
        async with processing_semaphore:
            status = await _call_with_retry(lambda: message.reply_text(f"\U0001F3A7 {file_name}\n⏳ Starting..."))

            # Only one slot's worth of files download at a time per pool (see
            # download_lock above) - if all slots are already busy, say so
            # instead of leaving "Starting..." up with no explanation for
            # however long that takes.
            if download_lock.locked():
                await _call_with_retry(lambda: status.edit_text(f"\U0001F3A7 {file_name}\n⏸️ Queued - waiting for its turn..."))

            async with download_lock:
                tg_file = await context.bot.get_file(media.file_id)
                total = original_size or tg_file.file_size or 0

                # With the Local Bot API Server, the file is already sitting
                # on this machine's disk (shared via the docker-compose bind
                # mount) - a plain copy instead of re-downloading over HTTP.
                local_source = resolve_local_file_path(tg_file.file_path, LOCAL_BOT_API_DATA_DIR)
                if local_source:
                    copy_report = make_progress_reporter(status, file_name, "\U0001F4E5 Fetching (local)...", "\U0001F3A7")
                    await copy_local_file(local_source, local_path, copy_report)
                else:
                    download_report = make_progress_reporter(status, file_name, "⬇️ Downloading...", "\U0001F3A7")
                    await download_with_progress(tg_file.file_path, local_path, total, download_report)

            # Compression (ffmpeg) runs one file at a time via COMPRESS_LOCK -
            # up to 10 jobs can be accepted and sit queued/downloading at
            # once, but only one actually compresses at any given moment.
            compressed = False
            duration = get_duration_seconds(local_path)
            if compressing:
                if COMPRESS_LOCK.locked():
                    await _call_with_retry(lambda: status.edit_text(f"\U0001F3A7 {file_name}\n⏸️ Queued - waiting for its turn to compress..."))

                async with COMPRESS_LOCK:
                    compress_report = make_compress_progress_reporter(status, file_name)
                    compressed_path = f"{local_path}.compressed.mp3"
                    await compress_audio_with_progress(local_path, compressed_path, duration, compress_report)
                    os.remove(local_path)
                    local_path = compressed_path
                    compressed = True
                    # Re-encoding changes the exact duration (bitrate/frame
                    # rounding) - re-probe the compressed file so Telegram's
                    # player gets the real figure instead of the original's.
                    duration = get_duration_seconds(local_path)

            # Tagging happens silently - no status update, per the requested flow.
            # The Overall Settings master switch can turn a tool off without
            # losing its saved value, so both the switch and the status
            # ("set") must agree before a tool actually runs.
            artist = (
                settings.get("artist")
                if settings.get("artist_status") == "set" and settings.get("artist_enabled", True)
                else None
            )
            if artist:
                set_artist_tag(local_path, artist)
            if settings.get("remove_cover_enabled"):
                remove_cover_art_tag(local_path)
            caption = (
                settings.get("caption")
                if settings.get("caption_status") == "set" and settings.get("caption_enabled", True)
                else None
            )

            upload_name = f"{os.path.splitext(file_name)[0]}.mp3" if compressed else file_name

            if upload_lock.locked():
                await _call_with_retry(lambda: status.edit_text(f"\U0001F3A7 {upload_name}\n⏸️ Queued - waiting for its turn to upload..."))

            async with upload_lock:
                upload_report = make_progress_reporter(status, upload_name, "⬆️ Uploading...", "\U0001F3A7")
                await upload_with_progress(
                    BOT_TOKEN, message.chat_id, local_path, upload_name, upload_report,
                    performer=artist, caption=caption, duration=duration, api_base_url=TELEGRAM_API_BASE_URL,
                )

            lines = [
                "✅ Process completed",
                f"\U0001F3A7 {upload_name}",
            ]
            if compressed:
                new_size = os.path.getsize(local_path)
                size_line = f"{human_size(original_size or new_size)} → {human_size(new_size)}"
                if original_size:
                    pct_change = (new_size - original_size) / original_size * 100
                    size_line += f" ({pct_change:+.1f}%)"
                lines.append(size_line)
                lines.append(f"\U0001F5DC️ Compressed to {COMPRESS_BITRATE}")
            if artist:
                lines.append(f"\U0001F3A4 Artist set to {artist}")
            if caption:
                lines.append("\U0001F4DD Caption set (shown below the audio)")
            await status.edit_text("\n".join(lines))
    except asyncio.CancelledError:
        try:
            if status:
                await status.edit_text(f"❌ {file_name}\nCancelled.")
            else:
                await message.reply_text(f"❌ {file_name}\nCancelled (was waiting for a free slot).")
        except Exception:
            pass
    except FloodControlError as err:
        # Telegram's cooldown blocks every job behind this one in the
        # upload queue regardless of what this process does, so rather
        # than sitting silent through it, tell the person what's happening
        # and restart once it passes - docker-compose's restart: always
        # brings the process straight back up to a clean state.
        # Telegram's self-reported retry_after can run to several hours
        # under a deep enough penalty - actually waiting that long would
        # leave the bot looking dead for the rest of the day, so cap the
        # countdown at 5 minutes regardless; a restart past that point
        # clears the cooldown's cause (the local Bot API server's own
        # connection/session state) just as well as waiting it out would.
        remaining = min(int(err.retry_after) + 1, 300)
        logger.warning("Flood control hit (retry_after=%ss) - restarting in %ss", err.retry_after, remaining)
        # A separate message, not an edit of the per-file status - that one
        # stays as whatever it last showed, and this one is its own thing
        # the person can watch count down, then it's gone once things are
        # normal again instead of leaving a stale "restarting" line behind.
        flood_msg = None
        try:
            flood_msg = await _call_with_retry(
                lambda r=remaining: message.reply_text(
                    f"\U0001F6A7 Flood control hit - Telegram is throttling this bot.\n"
                    f"Restarting in {r}s to clear it..."
                )
            )
        except Exception:
            pass
        while remaining > 0:
            step = min(30, remaining)
            await asyncio.sleep(step)
            remaining -= step
            try:
                if flood_msg and remaining > 0:
                    await _call_with_retry(
                        lambda r=remaining: flood_msg.edit_text(
                            f"\U0001F6A7 Flood control hit - Telegram is throttling this bot.\n"
                            f"Restarting in {r}s to clear it..."
                        )
                    )
            except Exception:
                pass
        try:
            if flood_msg:
                await _call_with_retry(lambda: flood_msg.delete())
        except Exception:
            pass
        os._exit(1)
    except Exception as err:
        logger.exception("Failed to process an audio upload")
        try:
            if status:
                await status.edit_text(f"❌ Something went wrong: {err}")
            else:
                await message.reply_text(f"❌ {file_name}\nSomething went wrong: {err}")
        except Exception:
            pass
    finally:
        try:
            os.remove(local_path)
        except OSError:
            pass


async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    telegram_id = update.effective_user.id
    tasks = list(ACTIVE_TASKS.get(telegram_id, []))
    # task.cancel() itself is pure in-process bookkeeping, done either way -
    # only the confirmation reply can hit flood control, and under a bad
    # enough cooldown it used to get silently dropped, making /cancel look
    # like it had done nothing even though it had.
    for task in tasks:
        task.cancel()
    if not tasks:
        await _call_with_retry(lambda: update.message.reply_text("Nothing is running right now."))
        return
    await _call_with_retry(lambda: update.message.reply_text(f"Cancelling {len(tasks)} running process(es)..."))


async def restart_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    telegram_id = update.effective_user.id
    if OWNER_TELEGRAM_ID is None or telegram_id != OWNER_TELEGRAM_ID:
        await _call_with_retry(lambda: update.message.reply_text("Not authorized."))
        return
    await _call_with_retry(lambda: update.message.reply_text("\U0001F504 Restarting..."))
    with open(RESTART_FLAG_PATH, "w") as f:
        f.write(str(update.message.chat_id))
    logger.info("Restart requested by %s - exiting for restart: always to pick back up.", telegram_id)
    os._exit(0)


async def _notify_if_pending_restart(application) -> None:
    if not os.path.exists(RESTART_FLAG_PATH):
        return
    try:
        with open(RESTART_FLAG_PATH) as f:
            chat_id = int(f.read().strip())
        await application.bot.send_message(chat_id, "✅ Restarted")
    except Exception:
        logger.exception("Failed to send the post-restart confirmation.")
    finally:
        try:
            os.remove(RESTART_FLAG_PATH)
        except OSError:
            pass


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    err = context.error
    if isinstance(err, Forbidden):
        # The user blocked the bot (or hasn't unblocked it yet) - nothing to
        # do, just skip the reply instead of crashing the update loop.
        logger.info("Skipped a reply - bot is blocked by that chat.")
        return
    if isinstance(err, (TimedOut, NetworkError)):
        # Transient connectivity blip talking to api.telegram.org - the
        # library already retries getUpdates on its own, so just log it.
        logger.warning("Network hiccup talking to Telegram: %s", err)
        return
    logger.exception("Unhandled error while processing an update", exc_info=err)


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("Set the BOT_TOKEN environment variable before running the bot.")
    if not db.SUPABASE_KEY:
        raise SystemExit("Set the SUPABASE_KEY environment variable before running the bot.")

    # PTB's default read_timeout (5s) is fine for small/quick calls, but
    # get_file on a large file makes the Bot API server (local or cloud)
    # fetch the whole file before it can answer - that can easily take
    # longer than 5s, which was timing out get_file even though nothing was
    # actually wrong. Same reasoning for connect/write/pool timeouts.
    builder = (
        Application.builder()
        .token(BOT_TOKEN)
        .connect_timeout(30)
        .read_timeout(120)
        .write_timeout(120)
        .pool_timeout(30)
        .post_init(_notify_if_pending_restart)
    )
    if LOCAL_BOT_API_URL:
        builder = builder.base_url(f"{LOCAL_BOT_API_URL}/bot").base_file_url(f"{LOCAL_BOT_API_URL}/file/bot").local_mode(True)
        logger.info("Using Local Bot API Server at %s", LOCAL_BOT_API_URL)
    application = builder.build()
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("cancel", cancel_command))
    application.add_handler(CommandHandler("restart", restart_command))
    application.add_handler(CallbackQueryHandler(on_button))
    application.add_handler(MessageHandler(filters.AUDIO | filters.Document.AUDIO, on_audio_message))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    application.add_error_handler(on_error)

    logger.info("Bot starting...")
    application.run_polling()


if __name__ == "__main__":
    main()
