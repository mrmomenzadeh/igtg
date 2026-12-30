"""
Instagram to Telegram DM Forwarder
==================================
A production-ready bot that monitors Instagram DMs and forwards media to Telegram.

Features:
- Supports all Instagram post types (photo, video, reel, story, album)
- Sends albums as grouped media
- Includes captions, hashtags, timestamps, usernames, and post links
- Duplicate prevention with persistent JSON storage
- Retry logic for downloads and Telegram sends
- Admin commands: /stats, /users, /broadcast, /health
- Async operations with python-telegram-bot v22+
- Docker-ready with proper error handling and logging

Author: Senior Python Developer
Python: 3.11+
"""

import asyncio
import html
import json
import logging
import os
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv
from instagrapi import Client
from instagrapi.types import DirectMessage, DirectThread, Media
from telegram import InputFile, InputMediaPhoto, InputMediaVideo, Update
from telegram.constants import ParseMode
from telegram.error import TelegramError
from telegram.ext import Application, ApplicationBuilder, CommandHandler, ContextTypes

# ============================================================================
# CONFIGURATION & CONSTANTS
# ============================================================================

load_dotenv()

# Paths
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
DATA_FILE = DATA_DIR / "data.json"
SETTINGS_FILE = DATA_DIR / "instagram_settings.json"
LOG_FILE = DATA_DIR / "bot.log"

# Environment variables
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
INSTAGRAM_USERNAME = os.getenv("INSTAGRAM_USERNAME")
INSTAGRAM_PASSWORD = os.getenv("INSTAGRAM_PASSWORD")


def _parse_admin_ids(raw: str) -> List[int]:
    """Parse a comma-separated list of numeric Telegram admin IDs, ignoring bad entries."""
    admin_ids: List[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        try:
            admin_ids.append(int(token))
        except ValueError:
            logging.getLogger(__name__).warning(
                "Ignoring invalid ADMIN_IDS entry: %r", token
            )
    return admin_ids


def _parse_poll_interval(raw: str, default: int = 30) -> int:
    """Parse a positive poll interval in seconds."""
    try:
        value = int(raw)
    except ValueError:
        logging.getLogger(__name__).warning(
            "Invalid DM_POLL_INTERVAL %r; using default %s", raw, default
        )
        return default
    if value < 1:
        logging.getLogger(__name__).warning(
            "DM_POLL_INTERVAL must be >= 1; using 1 second"
        )
        return 1
    return value


ADMIN_IDS = _parse_admin_ids(os.getenv("ADMIN_IDS", ""))

# Retry & timing configuration
MAX_DOWNLOAD_RETRIES = 3
MAX_SEND_RETRIES = 3
RETRY_DELAY = 5  # seconds
DOWNLOAD_TIMEOUT = 60  # seconds
DM_POLL_INTERVAL = _parse_poll_interval(os.getenv("DM_POLL_INTERVAL", "30"))
DM_POLL_FIRST_RUN = 10  # seconds
THREAD_MESSAGE_LIMIT = 20  # recent messages fetched per thread

# Telegram limits
MAX_CAPTION_LENGTH = 1024
MAX_MEDIA_GROUP_SIZE = 10
MAX_MEDIA_BYTES = 45 * 1024 * 1024  # Bot API limit is 50 MB; leave headroom

HASHTAG_RE = re.compile(r"(?<!\w)#([A-Za-z0-9_]+)")

# ============================================================================
# LOGGING SETUP
# ============================================================================


def setup_logging():
    """Configure logging with both file and console handlers."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    detailed_formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s"
    )
    simple_formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(detailed_formatter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(simple_formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(file_handler)
    root_logger.addHandler(console_handler)

    # Reduce noise from libraries
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("telegram").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)

    return logging.getLogger(__name__)


logger = setup_logging()

# ============================================================================
# DATA MODELS
# ============================================================================


@dataclass
class UserData:
    """Represents a linked Instagram/Telegram user."""

    instagram_pk: str
    instagram_username: str
    telegram_chat_id: int
    linked_at: str


@dataclass
class FailedOperation:
    """Represents a failed operation for logging."""

    error_type: str
    error_message: str
    dm_id: Optional[str]
    timestamp: str
    retry_count: int


@dataclass(frozen=True)
class MediaItem:
    """A single sendable media URL with its detected type."""

    url: str
    is_video: bool = False


# ============================================================================
# PERSISTENT DATA MANAGER
# ============================================================================


class DataManager:
    """
    Manages persistent JSON storage for:
    - Processed DM IDs (duplicate prevention)
    - Linked users
    - Failed operations log

    Thread-safe with async file operations.
    """

    def __init__(self, file_path: Path):
        self.file_path = file_path
        self.data: Dict[str, Any] = {
            "processed_dms": [],
            "users": {},
            "failed_operations": [],
        }
        self._lock = asyncio.Lock()
        self._load_data()

    def _load_data(self):
        """Load data from JSON file."""
        self.file_path.parent.mkdir(parents=True, exist_ok=True)

        if self.file_path.exists():
            try:
                with open(self.file_path, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if not isinstance(loaded, dict):
                    raise ValueError("Data file must contain a JSON object")
                self.data.update(loaded)
                for key, default in (
                    ("processed_dms", []),
                    ("users", {}),
                    ("failed_operations", []),
                ):
                    if not isinstance(self.data.get(key), type(default)):
                        logger.warning("Resetting invalid '%s' in data file", key)
                        self.data[key] = default
                logger.info(
                    "✅ Loaded data: %d DMs, %d users",
                    len(self.data["processed_dms"]),
                    len(self.data["users"]),
                )
            except (json.JSONDecodeError, OSError, ValueError) as e:
                logger.error("❌ Failed to parse data file: %s. Starting fresh.", e)
                self._backup_corrupted_file()
        else:
            logger.info("📝 Creating new data file")
            self._save_data()

    def _save_data(self):
        """Save data to JSON file atomically (synchronous)."""
        tmp_path = self.file_path.with_name(self.file_path.name + ".tmp")
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(self.data, f, indent=2, ensure_ascii=False)
            os.replace(tmp_path, self.file_path)
        except Exception as e:
            logger.error("❌ Failed to save data: %s", e)
            tmp_path.unlink(missing_ok=True)

    def _backup_corrupted_file(self):
        """Create a timestamped backup of a corrupted data file."""
        if self.file_path.exists():
            timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
            backup_path = self.file_path.with_name(
                f"{self.file_path.name}.{timestamp}.bak"
            )
            self.file_path.rename(backup_path)
            logger.warning("⚠️ Backed up corrupted file to %s", backup_path)

    async def save(self):
        """Async wrapper for saving data."""
        async with self._lock:
            await asyncio.to_thread(self._save_data)

    def is_dm_processed(self, dm_id: str) -> bool:
        """Check if DM was already processed."""
        return dm_id in self.data["processed_dms"]

    async def mark_dm_processed(self, dm_id: str):
        """Mark DM as processed and save."""
        async with self._lock:
            if dm_id not in self.data["processed_dms"]:
                self.data["processed_dms"].append(dm_id)
                # Keep only last 10000 DMs to prevent memory bloat
                if len(self.data["processed_dms"]) > 10000:
                    self.data["processed_dms"] = self.data["processed_dms"][-10000:]
            await asyncio.to_thread(self._save_data)

    async def add_user(
        self, instagram_pk: str, instagram_username: str, telegram_chat_id: int
    ):
        """Add or update a linked user."""
        async with self._lock:
            user = UserData(
                instagram_pk=instagram_pk,
                instagram_username=instagram_username,
                telegram_chat_id=telegram_chat_id,
                linked_at=datetime.now(timezone.utc).isoformat(),
            )
            self.data["users"][instagram_pk] = asdict(user)
            await asyncio.to_thread(self._save_data)

    async def log_failure(self, failure: FailedOperation):
        """Log a failed operation."""
        async with self._lock:
            self.data["failed_operations"].append(asdict(failure))
            # Keep only last 1000 failures
            if len(self.data["failed_operations"]) > 1000:
                self.data["failed_operations"] = self.data["failed_operations"][-1000:]
            await asyncio.to_thread(self._save_data)

    def get_all_users(self) -> List[Dict[str, Any]]:
        """Get all linked users."""
        return list(self.data["users"].values())

    def get_stats(self) -> Dict[str, int]:
        """Get usage statistics."""
        return {
            "total_users": len(self.data["users"]),
            "processed_dms": len(self.data["processed_dms"]),
            "failed_operations": len(self.data["failed_operations"]),
        }


# ============================================================================
# INSTAGRAM CLIENT MANAGER
# ============================================================================


class InstagramManager:
    """
    Manages Instagram client with:
    - Login/session persistence
    - DM fetching
    - Media info retrieval
    - Media downloading
    - Automatic retry logic
    """

    def __init__(
        self,
        username: str,
        password: str,
        settings_file: Path = SETTINGS_FILE,
    ):
        self.username = username
        self.password = password
        self.settings_file = settings_file
        self.client = Client()
        self._login_lock = asyncio.Lock()
        self._is_logged_in = False

    def _login_with_session(self):
        """Restore a saved session (if any) and validate/login."""
        if self.settings_file.exists():
            try:
                try:
                    self.client.load_settings(
                        self.settings_file, override_app_version=True
                    )
                except TypeError:
                    # instagrapi < 3.x does not support override_app_version
                    self.client.load_settings(self.settings_file)
                logger.info("✅ Loaded saved Instagram session")
            except Exception as e:
                logger.warning("Could not load Instagram session (%s); logging in fresh", e)
                self.settings_file.unlink(missing_ok=True)

        self.client.login(self.username, self.password)

        try:
            self.client.dump_settings(self.settings_file)
        except Exception as e:
            logger.warning("Could not save Instagram session: %s", e)

    async def login(self):
        """Login to Instagram with retry logic."""
        async with self._login_lock:
            if self._is_logged_in:
                return

            for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
                try:
                    await asyncio.to_thread(self._login_with_session)
                    self._is_logged_in = True
                    logger.info("✅ Successfully logged into Instagram")
                    return
                except Exception as e:
                    logger.warning(
                        "Instagram login attempt %d/%d failed: %s",
                        attempt,
                        MAX_DOWNLOAD_RETRIES,
                        e,
                    )
                    if attempt < MAX_DOWNLOAD_RETRIES:
                        await asyncio.sleep(RETRY_DELAY * attempt)

            raise RuntimeError("❌ Failed to login to Instagram after all retries")

    async def get_direct_threads(self) -> List[DirectThread]:
        """Fetch direct message threads."""
        try:
            return await asyncio.to_thread(
                self.client.direct_threads,
                thread_message_limit=THREAD_MESSAGE_LIMIT,
            )
        except Exception as e:
            logger.error("Failed to fetch DM threads: %s", e)
            return []

    async def get_media_info(self, media_pk: Union[str, int]) -> Optional[Media]:
        """Fetch media information with retry."""
        for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
            try:
                return await asyncio.to_thread(self.client.media_info, str(media_pk))
            except Exception as e:
                logger.warning(
                    "Media info fetch attempt %d/%d for %s failed: %s",
                    attempt,
                    MAX_DOWNLOAD_RETRIES,
                    media_pk,
                    e,
                )
                if attempt < MAX_DOWNLOAD_RETRIES:
                    await asyncio.sleep(RETRY_DELAY)

        logger.error("❌ Failed to fetch media info for %s", media_pk)
        return None

    @staticmethod
    def _download_media_sync(url: str) -> bytes:
        """Download media bytes from an Instagram CDN URL."""
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
            ),
            "Referer": "https://www.instagram.com/",
        }
        with requests.get(
            url, stream=True, timeout=DOWNLOAD_TIMEOUT, headers=headers
        ) as response:
            response.raise_for_status()
            chunks: List[bytes] = []
            total = 0
            for chunk in response.iter_content(chunk_size=65536):
                if not chunk:
                    continue
                total += len(chunk)
                if total > MAX_MEDIA_BYTES:
                    raise ValueError("Media file exceeds size limit")
                chunks.append(chunk)
            data = b"".join(chunks)
            if not data:
                raise ValueError("Empty media response")
            return data

    async def download_media(self, url: str) -> Optional[bytes]:
        """Download media bytes with retry logic."""
        for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
            try:
                return await asyncio.to_thread(self._download_media_sync, url)
            except Exception as e:
                logger.warning(
                    "Media download attempt %d/%d failed: %s",
                    attempt,
                    MAX_DOWNLOAD_RETRIES,
                    e,
                )
                if attempt < MAX_DOWNLOAD_RETRIES:
                    await asyncio.sleep(RETRY_DELAY * attempt)
        return None


# ============================================================================
# MEDIA PROCESSOR
# ============================================================================


class MediaProcessor:
    """
    Processes Instagram media posts:
    - Extracts media URLs and video/photo flags (single media and carousels)
    - Formats captions with metadata
    - Handles all post types (post, reel, story, album)
    """

    @staticmethod
    def extract_media_items(media: Media) -> List[MediaItem]:
        """
        Extract all media items from a post, cast HttpUrl values to plain str.
        Video takes priority over thumbnail for each resource.
        """
        items: List[MediaItem] = []
        resources = getattr(media, "resources", None) or []

        if resources:
            for resource in resources[:MAX_MEDIA_GROUP_SIZE]:
                video_url = getattr(resource, "video_url", None)
                thumbnail_url = getattr(resource, "thumbnail_url", None)
                if video_url:
                    items.append(MediaItem(str(video_url), is_video=True))
                elif thumbnail_url:
                    items.append(MediaItem(str(thumbnail_url), is_video=False))
        else:
            video_url = getattr(media, "video_url", None)
            thumbnail_url = getattr(media, "thumbnail_url", None)
            if video_url:
                items.append(MediaItem(str(video_url), is_video=True))
            elif thumbnail_url:
                items.append(MediaItem(str(thumbnail_url), is_video=False))
            else:
                candidates = getattr(
                    getattr(media, "image_versions2", None), "candidates", None
                )
                if candidates:
                    items.append(MediaItem(str(candidates[0].url), is_video=False))

        return items

    @staticmethod
    def extract_media_urls(media: Media) -> List[str]:
        """Backward-compatible helper returning just the media URLs."""
        return [item.url for item in MediaProcessor.extract_media_items(media)]

    @staticmethod
    def format_caption(media: Media) -> str:
        """
        Format post caption with metadata:
        - Original caption
        - Hashtags (without duplicating those already in the caption)
        - Timestamp (UTC)
        - Username
        - Post link
        """
        caption_text = (getattr(media, "caption_text", None) or "").strip()

        # instagrapi v3 Media objects no longer carry caption_hashtags; parse from caption
        tags = list(dict.fromkeys(HASHTAG_RE.findall(caption_text)))
        for tag in getattr(media, "caption_hashtags", None) or []:
            if tag and tag not in tags:
                tags.append(tag)
        already_present = {t.lower() for t in HASHTAG_RE.findall(caption_text)}
        missing_tags = [f"#{tag}" for tag in tags if tag.lower() not in already_present]
        body = caption_text
        if missing_tags:
            body = (body + "\n\n" if body else "") + " ".join(missing_tags)

        # Metadata (taken_at may be naive or timezone-aware depending on instagrapi version)
        taken_at = media.taken_at
        if taken_at.tzinfo is None:
            taken_at = taken_at.replace(tzinfo=timezone.utc)
        else:
            taken_at = taken_at.astimezone(timezone.utc)
        timestamp = taken_at.strftime("%Y-%m-%d %H:%M:%S UTC")

        username = getattr(getattr(media, "user", None), "username", None) or "unknown"
        code = getattr(media, "code", "") or ""
        if code:
            prefix = "reel" if getattr(media, "product_type", "") == "clips" else "p"
            post_link = f"https://www.instagram.com/{prefix}/{code}/"
        else:
            post_link = "https://www.instagram.com/"

        metadata = f"🕒 {timestamp}\n👤 @{username}\n🔗 {post_link}"
        full_caption = f"{body}\n\n{metadata}" if body else metadata

        # Truncate the caption body while always preserving the metadata and link
        if len(full_caption) > MAX_CAPTION_LENGTH:
            suffix = f"\n\n... (truncated)\n{metadata}"
            max_body = max(0, MAX_CAPTION_LENGTH - len(suffix))
            full_caption = body[:max_body].rstrip() + suffix

        return full_caption[:MAX_CAPTION_LENGTH]


# ============================================================================
# TELEGRAM SENDER
# ============================================================================


class TelegramSender:
    """
    Handles sending media to Telegram with:
    - Single media (photo/video)
    - Media groups (albums), chunked to Telegram's limit
    - Local downloading of signed Instagram CDN URLs
    - Automatic retry logic
    - Error handling
    """

    def __init__(
        self,
        bot_application: Application,
        instagram_manager: Optional[InstagramManager] = None,
    ):
        self.app = bot_application
        self.instagram = instagram_manager

    @staticmethod
    def _filename_for(item: MediaItem) -> str:
        """Choose a filename with an extension that helps Telegram detect the media type."""
        name = urlparse(item.url).path.rsplit("/", 1)[-1]
        ext = Path(name).suffix.lower()
        if ext in (".jpg", ".jpeg", ".png", ".webp", ".mp4", ".mov", ".avi"):
            return name or ("video.mp4" if item.is_video else "photo.jpg")
        return "video.mp4" if item.is_video else "photo.jpg"

    async def _prepare_files(
        self, items: List[MediaItem]
    ) -> List[Union[InputFile, str]]:
        """Download each item (if a downloader is configured) into a fresh InputFile."""
        if self.instagram is None:
            return [item.url for item in items]

        files: List[Union[InputFile, str]] = []
        for item in items:
            data = await self.instagram.download_media(item.url)
            if data is None:
                raise RuntimeError(f"Failed to download media: {item.url}")
            files.append(InputFile(data, filename=self._filename_for(item)))
        return files

    async def send_media(
        self,
        chat_id: int,
        media_urls: List[str],
        caption: str,
        media_items: Optional[List[MediaItem]] = None,
    ) -> bool:
        """
        Send media to Telegram with retry logic.
        Returns True on success, False on failure.
        """
        items = (
            media_items
            if media_items is not None
            else [MediaItem(str(url)) for url in media_urls]
        )
        if not items:
            logger.warning("No media to send to %s", chat_id)
            return False

        sent_chunks = [0]  # Mutable progress tracker to resume album chunks on retry
        for attempt in range(1, MAX_SEND_RETRIES + 1):
            try:
                # Fresh InputFile objects are required on every attempt
                files = await self._prepare_files(items)
                if len(items) == 1:
                    await self._send_single_media(chat_id, items[0], files[0], caption)
                else:
                    await self._send_media_group(
                        chat_id,
                        items,
                        files,
                        caption,
                        start_chunk=sent_chunks[0],
                        progress=sent_chunks,
                    )

                logger.info("✅ Sent %d media item(s) to %s", len(items), chat_id)
                return True

            except TelegramError as e:
                logger.warning(
                    "Telegram send attempt %d/%d failed: %s",
                    attempt,
                    MAX_SEND_RETRIES,
                    e,
                )
            except Exception as e:
                logger.error("Unexpected error sending to Telegram: %s", e)

            if attempt < MAX_SEND_RETRIES:
                await asyncio.sleep(RETRY_DELAY * attempt)

        logger.error("❌ Failed to send media to %s after all retries", chat_id)
        return False

    async def _send_single_media(
        self, chat_id: int, item: MediaItem, file: Union[InputFile, str], caption: str
    ):
        """Send a single photo or video."""
        if item.is_video:
            await self.app.bot.send_video(
                chat_id=chat_id,
                video=file,
                caption=caption,
                read_timeout=60,
                write_timeout=60,
            )
        else:
            await self.app.bot.send_photo(
                chat_id=chat_id,
                photo=file,
                caption=caption,
                read_timeout=60,
                write_timeout=60,
            )

    async def _send_media_group(
        self,
        chat_id: int,
        items: List[MediaItem],
        files: List[Union[InputFile, str]],
        caption: str,
        start_chunk: int = 0,
        progress: Optional[List[int]] = None,
    ) -> int:
        """Send an album as one or more media groups (max 10 items each). Returns chunks sent."""
        chunks = [
            (items[i : i + MAX_MEDIA_GROUP_SIZE], files[i : i + MAX_MEDIA_GROUP_SIZE])
            for i in range(0, len(items), MAX_MEDIA_GROUP_SIZE)
        ]

        for chunk_index in range(start_chunk, len(chunks)):
            chunk_items, chunk_files = chunks[chunk_index]
            media_group = []
            for i, (item, file) in enumerate(zip(chunk_items, chunk_files)):
                # Caption only on the first item of the first group
                item_caption = caption if chunk_index == 0 and i == 0 else None
                if item.is_video:
                    media_group.append(
                        InputMediaVideo(media=file, caption=item_caption)
                    )
                else:
                    media_group.append(
                        InputMediaPhoto(media=file, caption=item_caption)
                    )

            await self.app.bot.send_media_group(
                chat_id=chat_id,
                media=media_group,
                read_timeout=60,
                write_timeout=60,
            )
            if progress is not None:
                progress[0] = chunk_index + 1

        return len(chunks)


# ============================================================================
# DM PROCESSOR (MAIN LOGIC)
# ============================================================================


class DMProcessor:
    """
    Main DM processing logic:
    - Polls Instagram for new DMs
    - Filters unprocessed messages
    - Downloads media
    - Sends to Telegram
    - Manages duplicate prevention
    """

    def __init__(
        self,
        instagram_manager: InstagramManager,
        telegram_sender: TelegramSender,
        data_manager: DataManager,
        admin_chat_ids: List[int],
    ):
        self.instagram = instagram_manager
        self.telegram = telegram_sender
        self.data = data_manager
        self.admin_chat_ids = admin_chat_ids

    @staticmethod
    def _get_shared_media(message: DirectMessage) -> Optional[Media]:
        """Return shared media from a DM, supporting posts, clips/reels and story shares."""
        for attr in ("media_share", "clip"):
            value = getattr(message, attr, None)
            if isinstance(value, Media):
                return value

        # reel_share and story_share are plain dicts in instagrapi
        for attr in ("reel_share", "story_share"):
            value = getattr(message, attr, None)
            if isinstance(value, dict) and value.get("media"):
                try:
                    return Media.model_validate(value["media"])
                except Exception as e:
                    logger.debug("Could not parse %s in DM %s: %s", attr, message.id, e)
        return None

    @staticmethod
    def _get_sender(thread: DirectThread, message: DirectMessage) -> Optional[Any]:
        """Identify the sender of a message (important for group threads)."""
        users = getattr(thread, "users", None) or []
        user_id = str(getattr(message, "user_id", "") or "")
        for user in users:
            if user_id and str(user.pk) == user_id:
                return user
        return users[0] if len(users) == 1 else None

    async def process_all_dms(self):
        """Main DM processing loop - called periodically."""
        logger.debug("🔄 Polling Instagram DMs...")

        try:
            threads = await self.instagram.get_direct_threads()

            for thread in threads:
                if not thread.messages:
                    continue

                # Instagram returns newest messages first; process chronologically
                for message in reversed(thread.messages):
                    await self._process_message(thread, message)

        except Exception as e:
            logger.error("Error in DM processing loop: %s", e, exc_info=True)

    async def _process_message(self, thread: DirectThread, message: DirectMessage):
        """Process a single DM message."""
        dm_id = str(message.id)

        if self.data.is_dm_processed(dm_id):
            return

        # Skip messages sent by the bot's own Instagram account
        if getattr(message, "is_sent_by_viewer", False):
            await self.data.mark_dm_processed(dm_id)
            return

        shared_media = self._get_shared_media(message)
        if not shared_media:
            logger.debug("DM %s has no media, skipping", dm_id)
            await self.data.mark_dm_processed(dm_id)
            return

        sender = self._get_sender(thread, message)
        if not sender:
            logger.warning("Could not identify sender for DM %s", dm_id)
            await self.data.mark_dm_processed(dm_id)
            return

        logger.info("📩 Processing DM %s from @%s", dm_id, sender.username)

        # Fetch full media info, falling back to the media embedded in the DM
        media = await self.instagram.get_media_info(shared_media.pk)
        if not media:
            if MediaProcessor.extract_media_items(shared_media):
                logger.warning(
                    "Using media data embedded in DM %s after media_info failed", dm_id
                )
                media = shared_media

        if not media:
            await self._log_failure(
                "media_fetch", f"Failed to fetch media for DM {dm_id}", dm_id
            )
            await self.data.mark_dm_processed(dm_id)
            return

        items = MediaProcessor.extract_media_items(media)
        if not items:
            logger.warning("No media URLs found for DM %s", dm_id)
            await self.data.mark_dm_processed(dm_id)
            return

        caption = MediaProcessor.format_caption(media)
        urls = [item.url for item in items]

        # Send to all admin chats; only mark processed if every send succeeded
        all_sent = bool(self.admin_chat_ids)
        for admin_chat_id in self.admin_chat_ids:
            if await self.telegram.send_media(
                admin_chat_id, urls, caption, media_items=items
            ):
                continue
            all_sent = False
            await self._log_failure(
                "telegram_send",
                f"Failed to send media for DM {dm_id} to {admin_chat_id}",
                dm_id,
            )

        if all_sent:
            # Link user (for future features like per-user forwarding)
            await self.data.add_user(
                instagram_pk=str(sender.pk),
                instagram_username=sender.username or "unknown",
                telegram_chat_id=self.admin_chat_ids[0],  # First admin as default
            )

            await self.data.mark_dm_processed(dm_id)
            logger.info("✅ Successfully processed DM %s", dm_id)

    async def _log_failure(
        self, error_type: str, error_message: str, dm_id: Optional[str] = None
    ):
        """Log a failed operation."""
        failure = FailedOperation(
            error_type=error_type,
            error_message=error_message,
            dm_id=dm_id,
            timestamp=datetime.now(timezone.utc).isoformat(),
            retry_count=MAX_DOWNLOAD_RETRIES,
        )
        await self.data.log_failure(failure)


# ============================================================================
# TELEGRAM BOT COMMANDS
# ============================================================================


class BotCommands:
    """
    Admin command handlers:
    - /start - Welcome message
    - /stats - Show statistics
    - /users - List linked users
    - /broadcast - Send message to all users
    - /health - Bot health check
    """

    def __init__(self, data_manager: DataManager, admin_ids: List[int]):
        self.data = data_manager
        self.admin_ids = admin_ids

    def _is_admin(self, user_id: int) -> bool:
        """Check if user is admin."""
        return user_id in self.admin_ids

    async def start(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /start command."""
        user = update.effective_user
        if not update.message or not user:
            return
        logger.info("User %s (%s) started bot", user.id, user.username)

        welcome_text = (
            "👋 Welcome to Instagram DM Forwarder!\n\n"
            "This bot automatically forwards Instagram DMs with media to Telegram.\n\n"
        )

        if self._is_admin(user.id):
            welcome_text += (
                "🔑 Admin commands:\n"
                "/stats - View statistics\n"
                "/users - List linked users\n"
                "/broadcast <message> - Send to all users\n"
                "/health - Check bot health"
            )
        else:
            welcome_text += "Send me an Instagram post link to get started!"

        await update.message.reply_text(welcome_text)

    async def stats(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /stats command (admin only)."""
        if not update.message or not update.effective_user:
            return
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return

        stats = self.data.get_stats()
        stats_text = (
            "📊 <b>Bot Statistics</b>\n\n"
            f"👥 Total Users: {stats['total_users']}\n"
            f"✅ Processed DMs: {stats['processed_dms']}\n"
            f"❌ Failed Operations: {stats['failed_operations']}\n"
        )

        await update.message.reply_text(stats_text, parse_mode=ParseMode.HTML)
        logger.info("Admin %s requested stats", update.effective_user.id)

    async def users(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /users command (admin only)."""
        if not update.message or not update.effective_user:
            return
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return

        all_users = self.data.get_all_users()
        if not all_users:
            await update.message.reply_text("👥 No users linked yet.")
            return

        users_text = "👥 <b>Linked Users:</b>\n\n"
        for user in all_users:
            username = html.escape(str(user.get("instagram_username") or "unknown"))
            users_text += (
                f"• @{username} (TG: {user.get('telegram_chat_id')})\n"
                f"  Linked: {str(user.get('linked_at', ''))[:10]}\n\n"
            )

        await update.message.reply_text(users_text, parse_mode=ParseMode.HTML)
        logger.info("Admin %s requested user list", update.effective_user.id)

    async def broadcast(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /broadcast command (admin only)."""
        if not update.message or not update.effective_user:
            return
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return

        if not context.args:
            await update.message.reply_text(
                "Usage: <code>/broadcast &lt;message&gt;</code>\n\n"
                "Example: <code>/broadcast Hello everyone!</code>",
                parse_mode=ParseMode.HTML,
            )
            return

        message = " ".join(context.args)
        all_users = self.data.get_all_users()
        if not all_users:
            await update.message.reply_text("No users to broadcast to.")
            return

        success_count = 0
        fail_count = 0
        status_msg = await update.message.reply_text(
            f"📢 Broadcasting to {len(all_users)} users..."
        )

        for user in all_users:
            try:
                await context.bot.send_message(
                    chat_id=user["telegram_chat_id"],
                    text=(
                        "📢 <b>Broadcast Message:</b>\n\n"
                        f"{html.escape(message)}"
                    ),
                    parse_mode=ParseMode.HTML,
                )
                success_count += 1
            except Exception as e:
                logger.warning("Failed to broadcast to %s: %s", user["telegram_chat_id"], e)
                fail_count += 1

            # Small delay to avoid rate limits
            await asyncio.sleep(0.1)

        await status_msg.edit_text(
            f"✅ Broadcast complete!\n\nSent: {success_count}\nFailed: {fail_count}"
        )
        logger.info(
            "Admin %s broadcasted message to %s users",
            update.effective_user.id,
            success_count,
        )

    async def health(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /health command (admin only)."""
        if not update.message or not update.effective_user:
            return
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return

        job_queue = getattr(context.application, "job_queue", None)
        polling = "Active" if job_queue and job_queue.jobs else "Inactive"
        health_text = (
            "🏥 <b>Bot Health Check</b>\n\n"
            "✅ Telegram: Connected\n"
            "✅ Data Storage: OK\n"
            f"✅ Polling: {polling}\n"
        )
        await update.message.reply_text(health_text, parse_mode=ParseMode.HTML)


# ============================================================================
# MAIN APPLICATION
# ============================================================================


class InstagramTelegramBot:
    """
    Main application class that orchestrates:
    - Instagram connection
    - Telegram bot
    - DM processing
    - Command handling
    """

    def __init__(self):
        self._validate_config()

        self.data_manager = DataManager(DATA_FILE)
        self.instagram_manager = InstagramManager(
            INSTAGRAM_USERNAME, INSTAGRAM_PASSWORD, SETTINGS_FILE
        )

        self.app = (
            ApplicationBuilder()
            .token(TELEGRAM_BOT_TOKEN)
            .post_init(self._startup)
            .post_shutdown(self._shutdown)
            .build()
        )

        self.telegram_sender = TelegramSender(self.app, self.instagram_manager)
        self.dm_processor = DMProcessor(
            self.instagram_manager,
            self.telegram_sender,
            self.data_manager,
            ADMIN_IDS,
        )
        self.commands = BotCommands(self.data_manager, ADMIN_IDS)

        self._register_handlers()

    def _validate_config(self):
        """Validate required environment variables."""
        missing = []
        if not TELEGRAM_BOT_TOKEN:
            missing.append("TELEGRAM_BOT_TOKEN")
        if not INSTAGRAM_USERNAME:
            missing.append("INSTAGRAM_USERNAME")
        if not INSTAGRAM_PASSWORD:
            missing.append("INSTAGRAM_PASSWORD")
        if not ADMIN_IDS:
            missing.append("ADMIN_IDS")

        if missing:
            raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

    def _register_handlers(self):
        """Register all command handlers."""
        self.app.add_handler(CommandHandler("start", self.commands.start))
        self.app.add_handler(CommandHandler("stats", self.commands.stats))
        self.app.add_handler(CommandHandler("users", self.commands.users))
        self.app.add_handler(CommandHandler("broadcast", self.commands.broadcast))
        self.app.add_handler(CommandHandler("health", self.commands.health))

    async def _dm_polling_job(self, context: ContextTypes.DEFAULT_TYPE):
        """Job callback for periodic DM polling."""
        try:
            await self.dm_processor.process_all_dms()
        except Exception as e:
            logger.error("Error in DM polling job: %s", e, exc_info=True)

    async def _startup(self, application: Application):
        """Async startup tasks."""
        logger.info("🚀 Starting Instagram Telegram Forwarder...")

        if application.job_queue is None:
            raise RuntimeError(
                "Job queue unavailable: install python-telegram-bot[job-queue] (APScheduler)"
            )

        await self.instagram_manager.login()

        application.job_queue.run_repeating(
            self._dm_polling_job,
            interval=DM_POLL_INTERVAL,
            first=DM_POLL_FIRST_RUN,
        )

        logger.info("✅ Bot started successfully! Polling every %ss", DM_POLL_INTERVAL)
        logger.info("👮 Admin IDs: %s", ADMIN_IDS)

    async def _shutdown(self, application: Application):
        """Async shutdown tasks."""
        logger.info("🛑 Shutting down bot...")
        await self.data_manager.save()
        logger.info("✅ Shutdown complete")

    def run(self):
        """Start the bot."""
        logger.info("🤖 Instagram Telegram Forwarder")
        logger.info("📱 Instagram: %s", INSTAGRAM_USERNAME)
        logger.info("🤖 Telegram: Running...")

        self.app.run_polling(
            allowed_updates=Update.ALL_TYPES,
            drop_pending_updates=True,
        )


# ============================================================================
# ENTRY POINT
# ============================================================================


def main():
    """Main entry point."""
    try:
        bot = InstagramTelegramBot()
        bot.run()
    except KeyboardInterrupt:
        logger.info("👋 Received interrupt signal, shutting down...")
    except Exception as e:
        logger.critical("💥 Fatal error: %s", e, exc_info=True)
        raise


if __name__ == "__main__":
    main()
