import asyncio
import os
import shutil
import time
import uuid

import httpx
import mutagen
from mutagen.id3 import ID3, APIC, ID3NoHeaderError

# Voice-only (no music), so mono + a low bitrate costs nothing noticeable
# in clarity but roughly halves the file size compared to 128k stereo.
COMPRESS_BITRATE = "64k"


# Each progress reporter already throttles its own edits to ~1 per 1.2s,
# but that's per job - with several jobs running at once in the same chat
# (download/compress/upload for different files), their edits add up past
# Telegram's ~1-per-second-per-chat ceiling even though no single job is
# over its own limit. This gates the actual Telegram call across every job
# sharing a chat, so the combined rate stays under the real limit.
_CHAT_EDIT_LOCKS: dict[int, asyncio.Lock] = {}
_CHAT_LAST_EDIT: dict[int, float] = {}
MIN_CHAT_EDIT_INTERVAL = 1.1


async def _throttled_edit(status_msg, text: str) -> None:
    chat_id = status_msg.chat_id
    lock = _CHAT_EDIT_LOCKS.setdefault(chat_id, asyncio.Lock())
    async with lock:
        wait = MIN_CHAT_EDIT_INTERVAL - (time.monotonic() - _CHAT_LAST_EDIT.get(chat_id, 0.0))
        if wait > 0:
            await asyncio.sleep(wait)
        try:
            await status_msg.edit_text(text)
        except Exception:
            pass
        _CHAT_LAST_EDIT[chat_id] = time.monotonic()


class FloodControlError(Exception):
    """A sendAudio 429 that's the caller's problem, not this function's -
    bot.py shows the person a countdown and restarts the process instead of
    sitting the upload lock through Telegram's cooldown silently."""

    def __init__(self, retry_after: float):
        self.retry_after = retry_after
        super().__init__(f"Flood control: retry after {retry_after}s")


def get_duration_seconds(path: str) -> float | None:
    """Used to turn ffmpeg's microsecond progress counter into a percentage
    - without a known total duration there's nothing to divide by."""
    try:
        audio = mutagen.File(path)
    except Exception:
        return None
    if audio is not None and audio.info and getattr(audio.info, "length", None):
        return audio.info.length
    return None


def _format_duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    minutes, secs = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours:02d}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def make_compress_progress_reporter(status_msg, file_name: str):
    """Mirrors make_progress_reporter's throttling/dedup, but for a
    time-based (not byte-based) progress source - ffmpeg reports how much
    of the audio's duration it has encoded so far, not bytes."""
    state = {"last_edit": 0.0, "last_text": None}

    async def report(done_us: int, total_us: int, start: float, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - state["last_edit"] < 1.2:
            return
        state["last_edit"] = now
        pct = int(done_us * 100 / total_us) if total_us else 0
        cur = _format_duration(done_us / 1_000_000)
        tot = _format_duration(total_us / 1_000_000) if total_us else "?:??"
        text = (
            f"\U0001F5DC️ {file_name}\n"
            f"Compressing {progress_bar(pct)} {pct}%\n"
            f"{cur} / {tot}"
        )
        if text == state["last_text"]:
            return
        state["last_text"] = text
        await _throttled_edit(status_msg, text)

    return report


async def compress_audio_with_progress(
    input_path: str,
    output_path: str,
    duration_seconds: float | None,
    on_progress,
    bitrate: str = COMPRESS_BITRATE,
) -> None:
    """Transcodes to mp3 at a fixed bitrate via ffmpeg (must be on PATH - see
    the Dockerfile). -map_metadata 0 carries over any existing tags so a
    re-tag isn't required afterwards, though we still set artist/caption
    after this step to keep that logic in one place. -progress pipe:1 makes
    ffmpeg emit machine-readable key=value progress lines on stdout instead
    of its normal human stderr output, which is what lets this show a real
    percentage instead of just a static "Compressing..." message."""
    start = time.monotonic()
    total_us = int((duration_seconds or 0) * 1_000_000)
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-y", "-i", input_path,
        "-vn", "-map_metadata", "0", "-ac", "1", "-b:a", bitrate,
        "-progress", "pipe:1", "-nostats",
        output_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out_time_us = 0
    async for raw_line in proc.stdout:
        line = raw_line.decode(errors="ignore").strip()
        if line.startswith("out_time_ms="):
            try:
                out_time_us = int(line.split("=", 1)[1])
            except ValueError:
                continue
            if total_us:
                await on_progress(min(out_time_us, total_us), total_us, start)
    stderr = (await proc.stderr.read()).decode(errors="ignore")
    returncode = await proc.wait()
    if returncode != 0:
        raise RuntimeError(f"ffmpeg compression failed: {stderr[-400:]}")
    if total_us:
        await on_progress(total_us, total_us, start, force=True)

# When a Local Bot API Server (aiogram/telegram-bot-api) is running, getFile
# returns an absolute path *inside that container's filesystem*, always
# under this prefix. LOCAL_BOT_API_DATA_DIR (set in bot.py once the server
# is configured) is the same directory as it appears on the host, via the
# docker-compose bind mount - translating one into the other lets us read
# the file directly off disk instead of re-downloading it over HTTP.
LOCAL_API_CONTAINER_PREFIX = "/var/lib/telegram-bot-api"


def resolve_local_file_path(file_path: str, local_data_dir: str | None) -> str | None:
    if not local_data_dir or not file_path.startswith(LOCAL_API_CONTAINER_PREFIX):
        return None
    relative = file_path[len(LOCAL_API_CONTAINER_PREFIX):].lstrip("/\\")
    host_path = os.path.join(local_data_dir, relative)
    return host_path if os.path.isfile(host_path) else None

# Larger chunks mean fewer event-loop round-trips per transfer (an 11MB file
# at 64KB was ~180 awaits; at 512KB it's ~22) - pure Python/asyncio overhead
# reduction, separate from whatever the actual network link can do.
CHUNK_SIZE = 512 * 1024


def human_size(num: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if num < 1024 or unit == "GB":
            return f"{int(num)} {unit}" if unit == "B" else f"{num:.1f} {unit}"
        num /= 1024
    return f"{num:.1f} GB"


def progress_bar(pct: int, length: int = 12) -> str:
    filled = max(0, min(length, int(length * pct / 100)))
    return "▓" * filled + "░" * (length - filled)


def make_progress_reporter(status_msg, file_name: str, label: str, emoji: str):
    """Throttles message edits to ~1 per second (Telegram will rate-limit
    faster edits) and skips a repeat edit of identical text."""
    state = {"last_edit": 0.0, "last_text": None, "last_done": 0, "last_time": None}

    async def report(done: int, total: int, start: float, force: bool = False) -> None:
        now = time.monotonic()
        if state["last_time"] is None:
            state["last_time"] = start
        if not force and now - state["last_edit"] < 1.2:
            return
        state["last_edit"] = now
        pct = int(done * 100 / total) if total else 0
        # Speed since the last report, not since the transfer started - an
        # average-since-start number stays dragged down by the connection
        # setup time for the whole transfer instead of reflecting the
        # current real throughput.
        interval = max(now - state["last_time"], 0.001)
        speed = (done - state["last_done"]) / interval
        state["last_done"] = done
        state["last_time"] = now
        text = (
            f"{emoji} {file_name}\n"
            f"{label} {progress_bar(pct)} {pct}%\n"
            f"{human_size(done)} / {human_size(total)} ⚡ {human_size(speed)}/s"
        )
        if text == state["last_text"]:
            return
        state["last_text"] = text
        await _throttled_edit(status_msg, text)

    return report


async def copy_local_file(source_path: str, local_path: str, on_progress) -> None:
    """Used instead of download_with_progress when the file is already on
    this machine's disk (Local Bot API Server) - a plain copy is effectively
    instant, so there's no real transfer to show progress for."""
    start = time.monotonic()
    shutil.copyfile(source_path, local_path)
    size = os.path.getsize(local_path)
    await on_progress(size, size, start, force=True)


async def download_with_progress(file_url: str, local_path: str, total: int, on_progress) -> None:
    downloaded = 0
    start = time.monotonic()
    async with httpx.AsyncClient(timeout=None) as client:
        async with client.stream("GET", file_url) as resp:
            resp.raise_for_status()
            with open(local_path, "wb") as f:
                async for chunk in resp.aiter_bytes(CHUNK_SIZE):
                    f.write(chunk)
                    downloaded += len(chunk)
                    await on_progress(downloaded, total or downloaded, start)
    await on_progress(downloaded, total or downloaded, start, force=True)


def set_artist_tag(local_path: str, artist: str) -> None:
    audio = mutagen.File(local_path, easy=True)
    if audio is None:
        return
    audio["artist"] = [artist]
    audio.save()


def set_cover_art_tag(local_path: str, image_bytes: bytes, mime: str = "image/jpeg") -> None:
    """Embeds cover art as an ID3 APIC frame - works for mp3 (what every
    file is after compression, and what most uploads already are). Easy
    tags (set_artist_tag) don't cover APIC, so this talks to ID3 directly."""
    try:
        tags = ID3(local_path)
    except ID3NoHeaderError:
        tags = ID3()
    tags.delall("APIC")
    tags["APIC"] = APIC(encoding=3, mime=mime, type=3, desc="Cover", data=image_bytes)
    tags.save(local_path)


def remove_cover_art_tag(local_path: str) -> None:
    try:
        tags = ID3(local_path)
    except ID3NoHeaderError:
        return
    if tags.getall("APIC"):
        tags.delall("APIC")
        tags.save(local_path)


# mutagen's class name for a format isn't always what users expect to see
# (e.g. "OggVorbis" instead of "OGG") - this maps the common ones to a
# display label and the audio codec name shown next to it.
FORMAT_LABELS = {
    "MP3": ("MP3", "mp3"),
    "MP4": ("M4A/MP4", "aac"),
    "OggVorbis": ("OGG", "vorbis"),
    "OggOpus": ("OGG", "opus"),
    "FLAC": ("FLAC", "flac"),
    "WAVE": ("WAV", "pcm"),
}


def get_audio_info(local_path: str) -> dict:
    audio = mutagen.File(local_path)
    easy = mutagen.File(local_path, easy=True)
    info = audio.info if audio else None

    def tag(key: str) -> str:
        if easy and key in easy and easy[key]:
            return easy[key][0]
        return "—"

    cls_name = type(audio).__name__ if audio else "Unknown"
    format_label, codec = FORMAT_LABELS.get(cls_name, (cls_name, cls_name.lower()))

    cover = "No"
    try:
        if ID3(local_path).getall("APIC"):
            cover = "Yes"
    except ID3NoHeaderError:
        pass

    return {
        "format_label": format_label,
        "codec": codec,
        "duration": _format_duration(info.length) if info and getattr(info, "length", None) else "—",
        "bitrate": f"{int(info.bitrate / 1000)} kbps" if info and getattr(info, "bitrate", None) else "—",
        "sample_rate": f"{info.sample_rate} Hz" if info and getattr(info, "sample_rate", None) else "—",
        "channels": info.channels if info and getattr(info, "channels", None) else "—",
        "size": os.path.getsize(local_path),
        "title": tag("title"),
        "artist": tag("artist"),
        "album": tag("album"),
        "cover": cover,
    }


def _build_multipart(fields: dict, file_field: str, filename: str, file_bytes: bytes, content_type: str):
    boundary = uuid.uuid4().hex
    parts = []
    for key, value in fields.items():
        if value is None:
            continue
        parts.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode("utf-8")
        )
    parts.append(
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
            f"Content-Type: {content_type}\r\n\r\n"
        ).encode("utf-8")
    )
    parts.append(file_bytes)
    parts.append(f"\r\n--{boundary}--\r\n".encode("utf-8"))
    return b"".join(parts), boundary


async def upload_with_progress(
    bot_token: str,
    chat_id: int,
    local_path: str,
    filename: str,
    on_progress,
    performer: str | None = None,
    caption: str | None = None,
    duration: float | None = None,
    api_base_url: str = "https://api.telegram.org",
) -> dict:
    """Sends the file via a manually-built multipart body, streamed through a
    chunked request, so upload progress can be tracked the same way download
    progress is - python-telegram-bot's own send_audio() has no such hook."""
    with open(local_path, "rb") as f:
        file_bytes = f.read()

    fields = {"chat_id": str(chat_id)}
    if performer:
        fields["performer"] = performer
    if caption:
        fields["caption"] = caption
    # Without this, Telegram's player can't show a length up front - it has
    # to probe the stream itself, which it often fails to do, showing
    # "0:00 / -:--" instead of the real runtime.
    if duration:
        fields["duration"] = str(int(duration))

    body, boundary = _build_multipart(fields, "audio", filename, file_bytes, "audio/mpeg")
    total = len(body)
    sent = 0
    start = time.monotonic()

    async def body_stream():
        nonlocal sent
        for i in range(0, total, CHUNK_SIZE):
            chunk = body[i : i + CHUNK_SIZE]
            yield chunk
            sent += len(chunk)
            await on_progress(sent, total, start)
        await on_progress(sent, total, start, force=True)

    url = f"{api_base_url}/bot{bot_token}/sendAudio"
    headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}

    # A batch upload keeps several other jobs' status-message edits firing in
    # the same chat while this one sends - easily enough, on its own, to push
    # the chat over Telegram's flood-control threshold even though sendAudio
    # itself is already serialized via TRANSFER_LOCK. A long cooldown here
    # used to just be slept through inline, holding the upload lock (and
    # every job queued behind it) silent and motionless for however long
    # Telegram demanded - raising instead lets bot.py tell the person what's
    # happening and restart clean once the cooldown passes.
    # No timeout at all let a stalled local Bot API server hang this call
    # forever, holding the upload lock and jamming every job queued behind
    # it. Connect/write get a generous allowance for a slow upload; read
    # just needs to survive the server's own processing of the file.
    timeout = httpx.Timeout(connect=15.0, write=300.0, read=60.0, pool=15.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.post(url, content=body_stream(), headers=headers)
        if resp.status_code == 429:
            try:
                retry_after = resp.json().get("parameters", {}).get("retry_after", 5)
            except Exception:
                retry_after = 5
            raise FloodControlError(retry_after)
        resp.raise_for_status()
        data = resp.json()
        if not data.get("ok"):
            raise RuntimeError(data.get("description", "sendAudio failed"))
        return data["result"]
