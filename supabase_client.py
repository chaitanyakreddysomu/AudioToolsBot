import os

import httpx

SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://uqepaenyespzoduffhds.supabase.co")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")

HEADERS = {
    "apikey": SUPABASE_KEY,
    "Authorization": f"Bearer {SUPABASE_KEY}",
    "Content-Type": "application/json",
}

# Mirrors the audio_tools table - see schema.sql. What a user gets before
# they've ever touched a setting (no row yet).
AUDIO_TOOLS_DEFAULTS = {
    "artist": None,
    "artist_status": "unset",  # unset | set | removed - drives the button color
    "caption": None,
    "caption_status": "unset",  # unset | set | removed - drives the button color
    # Overall Settings master switches - independent of whether a value is
    # actually set. Artist/caption default on so existing users keep their
    # current behaviour; compression defaults off since that feature isn't
    # built yet.
    "artist_enabled": True,
    "caption_enabled": True,
    "compression_enabled": False,
    # Strips any cover art already embedded in a file before it's uploaded
    # back - off by default so existing covers are left alone.
    "remove_cover_enabled": False,
}


async def _get_row(table: str, telegram_id: int, defaults: dict) -> dict:
    url = f"{SUPABASE_URL}/rest/v1/{table}"
    params = {"select": "*", "telegram_id": f"eq.{telegram_id}"}
    async with httpx.AsyncClient(timeout=10) as client:
        res = await client.get(url, headers=HEADERS, params=params)
        res.raise_for_status()
        rows = res.json()
    if rows:
        return {**defaults, **rows[0]}
    return {**defaults, "telegram_id": telegram_id}


async def _upsert_row(table: str, telegram_id: int, fields: dict) -> dict:
    url = f"{SUPABASE_URL}/rest/v1/{table}"
    headers = {**HEADERS, "Prefer": "resolution=merge-duplicates,return=representation"}
    payload = {"telegram_id": telegram_id, **fields}
    async with httpx.AsyncClient(timeout=10) as client:
        res = await client.post(url, headers=headers, params={"on_conflict": "telegram_id"}, json=payload)
        res.raise_for_status()
        rows = res.json()
    return rows[0] if rows else payload


# ---------------------------------------------------------------- users ----

async def upsert_user(telegram_id: int, username: str | None, full_name: str) -> dict:
    """Called on every /start. joined_at is left out of the payload so the
    table's default (now(), set once on first insert) survives every later
    /start instead of getting bumped forward each time."""
    return await _upsert_row("users", telegram_id, {"username": username, "full_name": full_name})


# ----------------------------------------------------------- audio tools ---

async def get_audio_settings(telegram_id: int) -> dict:
    return await _get_row("audio_tools", telegram_id, AUDIO_TOOLS_DEFAULTS)


async def upsert_audio_settings(telegram_id: int, **fields) -> dict:
    return await _upsert_row("audio_tools", telegram_id, fields)


# ---------------------------------------------------------- cover tools ----

COVER_TOOLS_DEFAULTS = {
    "cover_status": "unset",  # unset | set | removed - drives the button color
    "cover_file_id": None,
}


async def get_cover_settings(telegram_id: int) -> dict:
    return await _get_row("cover_tools", telegram_id, COVER_TOOLS_DEFAULTS)


async def upsert_cover_settings(telegram_id: int, **fields) -> dict:
    return await _upsert_row("cover_tools", telegram_id, fields)
