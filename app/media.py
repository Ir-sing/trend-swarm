import asyncio
import re
from urllib.parse import urljoin, urlsplit

import httpx

from app.math_engine import source_host
from app.usage import metered_stream


IMAGE_EXTENSIONS = {"jpg", "jpeg", "png", "webp", "gif", "avif"}
VIDEO_EXTENSIONS = {"mp4", "webm", "mov"}
AUDIO_EXTENSIONS = {"mp3", "m4a", "aac", "ogg", "oga", "opus", "wav"}
IMAGE_BYTES = 350_000
VIDEO_BYTES = 2_000_000


def media_ref(base: str, url: str | None, kind: str | None = None) -> dict | None:
    if not isinstance(url, str) or not url:
        return None
    target = urljoin(base, url)
    try:
        parts = urlsplit(target)
        host, base_host = parts.hostname, source_host(base)
        if parts.scheme != "https" or parts.username is not None or not host or parts.port not in (None, 443):
            return None
    except ValueError:
        return None
    # Attachments stay on the feed's public domain or its known first-party CDN.
    is_telegram_cdn = base_host == "t.me" and re.fullmatch(r"cdn\d*\.(?:telegram-cdn\.org|telesco\.pe)", host)
    is_youtube_preview = base_host in ("youtube.com", "youtu.be") and host == "i.ytimg.com"
    if not (source_host(target) == base_host or is_telegram_cdn or is_youtube_preview):
        return None
    suffix = parts.path.rsplit(".", 1)[-1].lower()
    if kind is None:
        if suffix in IMAGE_EXTENSIONS:
            kind = "image"
        elif suffix in VIDEO_EXTENSIONS:
            kind = "video"
        elif suffix in AUDIO_EXTENSIONS:
            kind = "audio"
    return {"url": target, "kind": kind} if kind in ("image", "video", "video_preview", "audio") else None


def first_media_candidates(refs) -> list[dict]:
    entries = {}
    for ref in refs:
        if ref:
            entries.setdefault(ref["kind"], ref)
    return list(entries.values())


def feed_media(base: str, entry: dict) -> list[dict]:
    refs = []
    for enclosure in [*(entry.get("media_content") or ()), *(entry.get("enclosures") or ())]:
        media_type = str(enclosure.get("type") or enclosure.get("medium") or "").split("/", 1)[0]
        if media_type in ("image", "video", "audio", ""):
            refs.append(media_ref(base, enclosure.get("url") or enclosure.get("href"), media_type or None))
    video_id = entry.get("yt_videoid")
    if isinstance(video_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{11}", video_id):
        refs.append(media_ref(base, f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg", "video_preview"))
    return first_media_candidates(refs)


def telegram_media(base: str, message) -> list[dict]:
    refs = []
    for item in message.select("video[src]"):
        refs.append(media_ref(base, item.get("src"), "video"))
    for item in message.select("audio[src]"):
        refs.append(media_ref(base, item.get("src"), "audio"))
    for name, kind in ((".tgme_widget_message_photo_wrap", "image"), (".tgme_widget_message_video_thumb", "video_preview")):
        element = message.select_one(name)
        match = re.search(r"url\(\s*['\"]?(https://[^)'\"\s]+)", element.get("style", "")) if element else None
        if match:
            refs.append(media_ref(base, match[1], kind))
    return first_media_candidates(refs)


async def media_bytes(client: httpx.AsyncClient, ref: dict) -> bytes:
    is_timed = ref["kind"] in {"video", "audio"}
    limit = VIDEO_BYTES if is_timed else IMAGE_BYTES
    headers = {"Range": f"bytes=0-{limit - 1}"} if is_timed else {}
    async with metered_stream(client, "media", "GET", ref["url"], headers=headers, follow_redirects=False) as response:
        prefix = (ref["kind"] if is_timed else "image") + "/"
        if response.status_code not in (200, 206) or not response.headers.get("content-type", "").lower().startswith(prefix):
            return b""
        chunks = bytearray()
        async for chunk in response.aiter_bytes(chunk_size=16384):
            chunks.extend(chunk[:limit - len(chunks)])
            if len(chunks) == limit:
                break
        return bytes(chunks)


async def decode_visual(data: bytes, kind: str) -> bytes:
    filters = "scale=384:384:force_original_aspect_ratio=decrease"
    if kind == "video":
        filters = ("fps=1,scale=192:192:force_original_aspect_ratio=decrease,"
                   "pad=192:192:(ow-iw)/2:(oh-ih)/2,tile=2x2:nb_frames=3")
    code, output, _ = await decode_media(data, "-an", "-sn", "-vf", filters, "-frames:v", "1",
                                         "-f", "image2pipe", "-c:v", "mjpeg")
    return output if code == 0 and output.startswith(b"\xff\xd8") else b""


async def decode_speech(data: bytes) -> bytes | None:
    code, output, error = await decode_media(data, "-map", "0:a:0", "-t", "12", "-ac", "1",
                                             "-ar", "16000", "-c:a", "pcm_s16le", "-f", "wav")
    if b"matches no streams" in error:
        return None
    if code != 0 or len(output) <= 78 or not output.startswith(b"RIFF"):
        raise ValueError("Аудиодорожка не декодирована")
    return output


async def decode_media(data: bytes, *options: str) -> tuple[int, bytes, bytes]:
    process = await asyncio.create_subprocess_exec(
        "ffmpeg", "-v", "error", "-threads", "1", "-filter_threads", "1", "-protocol_whitelist", "pipe",
        "-i", "pipe:0", *options, "pipe:1",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        output, error = await asyncio.wait_for(process.communicate(data), timeout=12)
    except (TimeoutError, asyncio.CancelledError):
        if process.returncode is None:
            process.kill()
            await process.wait()
        raise
    return process.returncode, output, error
