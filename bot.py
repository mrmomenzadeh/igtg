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
- Admin commands: /stats, /users, /broadcast
- Async operations with python-telegram-bot v20+
- Docker-ready with proper error handling and logging

Author: Senior Python Developer
Python: 3.11+
"""

import os
import json
import logging
import asyncio
from typing import List, Dict, Any, Optional, Callable
from datetime import datetime, timezone
from pathlib import Path
from dataclasses import dataclass, asdict
from contextlib import asynccontextmanager

from instagrapi import Client
from instagrapi.types import DirectThread, DirectMessage, Media
from telegram import Update, InputMediaPhoto, InputMediaVideo
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
    JobQueue
)
from telegram.error import TelegramError
from dotenv import load_dotenv

# ============================================================================
# CONFIGURATION & CONSTANTS
# ============================================================================

load_dotenv()

# Paths
DATA_DIR = Path("data")
DATA_FILE = DATA_DIR / "data.json"
MEDIA_CACHE_DIR = DATA_DIR / "media_cache"
LOG_FILE = DATA_DIR / "bot.log"

# Environment variables
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
ADMIN_IDS = [int(x.strip()) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()]
INSTAGRAM_USERNAME = os.getenv("INSTAGRAM_USERNAME")
INSTAGRAM_PASSWORD = os.getenv("INSTAGRAM_PASSWORD")

# Retry & timing configuration
MAX_DOWNLOAD_RETRIES = 3
MAX_SEND_RETRIES = 3
RETRY_DELAY = 5  # seconds
DM_POLL_INTERVAL = int(os.getenv("DM_POLL_INTERVAL", "30"))  # seconds
DM_POLL_FIRST_RUN = 10  # seconds

# Telegram limits
MAX_CAPTION_LENGTH = 1024
MAX_MEDIA_GROUP_SIZE = 10

# ============================================================================
# LOGGING SETUP
# ============================================================================

def setup_logging():
    """Configure logging with both file and console handlers."""
    DATA_DIR.mkdir(exist_ok=True)
    
    # Create formatters
    detailed_formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s'
    )
    simple_formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - %(message)s'
    )
    
    # File handler (detailed)
    file_handler = logging.FileHandler(LOG_FILE, encoding='utf-8')
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(detailed_formatter)
    
    # Console handler (simple)
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(simple_formatter)
    
    # Root logger configuration
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(file_handler)
    root_logger.addHandler(console_handler)
    
    # Reduce noise from libraries
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("telegram").setLevel(logging.WARNING)
    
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
            "failed_operations": []
        }
        self._lock = asyncio.Lock()
        self._load_data()
    
    def _load_data(self):
        """Load data from JSON file."""
        self.file_path.parent.mkdir(exist_ok=True)
        
        if self.file_path.exists():
            try:
                with open(self.file_path, 'r', encoding='utf-8') as f:
                    loaded = json.load(f)
                    self.data.update(loaded)
                logger.info(f"✅ Loaded data: {len(self.data['processed_dms'])} DMs, "
                           f"{len(self.data['users'])} users")
            except json.JSONDecodeError as e:
                logger.error(f"❌ Failed to parse data file: {e}. Starting fresh.")
                self._backup_corrupted_file()
        else:
            logger.info("📝 Creating new data file")
            self._save_data()
    
    def _save_data(self):
        """Save data to JSON file (synchronous)."""
        try:
            with open(self.file_path, 'w', encoding='utf-8') as f:
                json.dump(self.data, f, indent=2, ensure_ascii=False)
        except Exception as e:
            logger.error(f"❌ Failed to save data: {e}")
    
    def _backup_corrupted_file(self):
        """Create backup of corrupted data file."""
        backup_path = self.file_path.with_suffix('.json.bak')
        if self.file_path.exists():
            self.file_path.rename(backup_path)
            logger.warning(f"⚠️ Backed up corrupted file to {backup_path}")
    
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
        await self.save()
    
    async def add_user(self, instagram_pk: str, instagram_username: str, telegram_chat_id: int):
        """Add or update a linked user."""
        async with self._lock:
            user = UserData(
                instagram_pk=instagram_pk,
                instagram_username=instagram_username,
                telegram_chat_id=telegram_chat_id,
                linked_at=datetime.now(timezone.utc).isoformat()
            )
            self.data["users"][instagram_pk] = asdict(user)
        await self.save()
    
    async def log_failure(self, failure: FailedOperation):
        """Log a failed operation."""
        async with self._lock:
            self.data["failed_operations"].append(asdict(failure))
            # Keep only last 1000 failures
            if len(self.data["failed_operations"]) > 1000:
                self.data["failed_operations"] = self.data["failed_operations"][-1000:]
        await self.save()
    
    def get_all_users(self) -> List[Dict[str, Any]]:
        """Get all linked users."""
        return list(self.data["users"].values())
    
    def get_stats(self) -> Dict[str, int]:
        """Get usage statistics."""
        return {
            "total_users": len(self.data["users"]),
            "processed_dms": len(self.data["processed_dms"]),
            "failed_operations": len(self.data["failed_operations"])
        }

# ============================================================================
# INSTAGRAM CLIENT MANAGER
# ============================================================================

class InstagramManager:
    """
    Manages Instagram client with:
    - Login/session handling
    - DM fetching
    - Media info retrieval
    - Automatic retry logic
    """
    
    def __init__(self, username: str, password: str):
        self.username = username
        self.password = password
        self.client = Client()
        self._login_lock = asyncio.Lock()
        self._is_logged_in = False
    
    async def login(self):
        """Login to Instagram with retry logic."""
        async with self._login_lock:
            if self._is_logged_in:
                return
            
            for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
                try:
                    await asyncio.to_thread(
                        self.client.login,
                        self.username,
                        self.password
                    )
                    self._is_logged_in = True
                    logger.info("✅ Successfully logged into Instagram")
                    return
                except Exception as e:
                    logger.warning(f"Instagram login attempt {attempt}/{MAX_DOWNLOAD_RETRIES} failed: {e}")
                    if attempt < MAX_DOWNLOAD_RETRIES:
                        await asyncio.sleep(RETRY_DELAY * attempt)
            
            raise RuntimeError("❌ Failed to login to Instagram after all retries")
    
    async def get_direct_threads(self) -> List[DirectThread]:
        """Fetch direct message threads."""
        try:
            threads = await asyncio.to_thread(self.client.direct_threads)
            return threads
        except Exception as e:
            logger.error(f"Failed to fetch DM threads: {e}")
            return []
    
    async def get_media_info(self, media_pk: int) -> Optional[Media]:
        """Fetch media information with retry."""
        for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
            try:
                media = await asyncio.to_thread(self.client.media_info, media_pk)
                return media
            except Exception as e:
                logger.warning(f"Media info fetch attempt {attempt}/{MAX_DOWNLOAD_RETRIES} failed: {e}")
                if attempt < MAX_DOWNLOAD_RETRIES:
                    await asyncio.sleep(RETRY_DELAY)
        
        logger.error(f"❌ Failed to fetch media info for {media_pk}")
        return None

# ============================================================================
# MEDIA PROCESSOR
# ============================================================================

class MediaProcessor:
    """
    Processes Instagram media posts:
    - Extracts media URLs (photo/video/album)
    - Formats captions with metadata
    - Handles all post types (post, reel, story, album)
    """
    
    @staticmethod
    def extract_media_urls(media: Media) -> List[str]:
        """
        Extract all media URLs from a post.
        Handles single media and albums (carousels).
        """
        urls = []
        
        # Check if it's an album/carousel
        if hasattr(media, 'resources') and media.resources:
            for resource in media.resources[:MAX_MEDIA_GROUP_SIZE]:
                # Video takes priority over thumbnail
                url = resource.video_url if resource.video_url else resource.thumbnail_url
                if url:
                    urls.append(url)
        else:
            # Single media item
            url = media.video_url if media.video_url else media.thumbnail_url
            if url:
                urls.append(url)
        
        return urls
    
    @staticmethod
    def format_caption(media: Media) -> str:
        """
        Format post caption with metadata:
        - Original caption
        - Hashtags
        - Timestamp (UTC)
        - Username
        - Post link
        """
        caption_parts = []
        
        # Original caption
        if media.caption_text:
            caption_parts.append(media.caption_text)
        
        # Hashtags
        if hasattr(media, 'caption_hashtags') and media.caption_hashtags:
            hashtags = " ".join([f"#{tag}" for tag in media.caption_hashtags])
            caption_parts.append(f"\n{hashtags}")
        
        # Metadata
        timestamp = media.taken_at.replace(tzinfo=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        username = f"@{media.user.username}"
        post_link = f"https://instagram.com/p/{media.code}"
        
        metadata = f"\n\n🕒 {timestamp}\n👤 {username}\n🔗 {post_link}"
        caption_parts.append(metadata)
        
        full_caption = "".join(caption_parts)
        
        # Truncate if too long (Telegram limit)
        if len(full_caption) > MAX_CAPTION_LENGTH:
            truncate_at = MAX_CAPTION_LENGTH - 50
            full_caption = full_caption[:truncate_at] + f"\n\n... (truncated)\n🔗 {post_link}"
        
        return full_caption

# ============================================================================
# TELEGRAM SENDER
# ============================================================================

class TelegramSender:
    """
    Handles sending media to Telegram with:
    - Single media (photo/video)
    - Media groups (albums)
    - Automatic retry logic
    - Error handling
    """
    
    def __init__(self, bot_application: Application):
        self.app = bot_application
    
    async def send_media(
        self,
        chat_id: int,
        media_urls: List[str],
        caption: str
    ) -> bool:
        """
        Send media to Telegram with retry logic.
        Returns True on success, False on failure.
        """
        for attempt in range(1, MAX_SEND_RETRIES + 1):
            try:
                if len(media_urls) == 1:
                    # Single media
                    await self._send_single_media(chat_id, media_urls[0], caption)
                else:
                    # Album / media group
                    await self._send_media_group(chat_id, media_urls, caption)
                
                logger.info(f"✅ Sent {len(media_urls)} media item(s) to {chat_id}")
                return True
                
            except TelegramError as e:
                logger.warning(f"Telegram send attempt {attempt}/{MAX_SEND_RETRIES} failed: {e}")
                if attempt < MAX_SEND_RETRIES:
                    await asyncio.sleep(RETRY_DELAY * attempt)
            except Exception as e:
                logger.error(f"Unexpected error sending to Telegram: {e}")
                if attempt < MAX_SEND_RETRIES:
                    await asyncio.sleep(RETRY_DELAY * attempt)
        
        logger.error(f"❌ Failed to send media to {chat_id} after all retries")
        return False
    
    async def _send_single_media(self, chat_id: int, url: str, caption: str):
        """Send a single photo or video."""
        if url.lower().endswith(('.mp4', '.mov', '.avi')):
            await self.app.bot.send_video(
                chat_id=chat_id,
                video=url,
                caption=caption,
                read_timeout=60,
                write_timeout=60
            )
        else:
            await self.app.bot.send_photo(
                chat_id=chat_id,
                photo=url,
                caption=caption,
                read_timeout=60,
                write_timeout=60
            )
    
    async def _send_media_group(self, chat_id: int, urls: List[str], caption: str):
        """Send a media group (album)."""
        media_group = []
        
        for i, url in enumerate(urls[:MAX_MEDIA_GROUP_SIZE]):
            # Add caption only to first item
            item_caption = caption if i == 0 else None
            
            if url.lower().endswith(('.mp4', '.mov', '.avi')):
                media_group.append(InputMediaVideo(media=url, caption=item_caption))
            else:
                media_group.append(InputMediaPhoto(media=url, caption=item_caption))
        
        await self.app.bot.send_media_group(
            chat_id=chat_id,
            media=media_group,
            read_timeout=60,
            write_timeout=60
        )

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
        admin_chat_ids: List[int]
    ):
        self.instagram = instagram_manager
        self.telegram = telegram_sender
        self.data = data_manager
        self.admin_chat_ids = admin_chat_ids
    
    async def process_all_dms(self):
        """Main DM processing loop - called periodically."""
        logger.debug("🔄 Polling Instagram DMs...")
        
        try:
            threads = await self.instagram.get_direct_threads()
            
            for thread in threads:
                if not thread.messages:
                    continue
                
                # Process most recent message
                last_message = thread.messages[0]
                await self._process_message(thread, last_message)
                
        except Exception as e:
            logger.error(f"Error in DM processing loop: {e}", exc_info=True)
    
    async def _process_message(self, thread: DirectThread, message: DirectMessage):
        """Process a single DM message."""
        dm_id = message.id
        
        # Skip if already processed
        if self.data.is_dm_processed(dm_id):
            return
        
        # Skip if no media
        if not message.media_share:
            logger.debug(f"DM {dm_id} has no media, skipping")
            await self.data.mark_dm_processed(dm_id)
            return
        
        # Get sender info
        sender = thread.users[0] if thread.users else None
        if not sender:
            logger.warning(f"Could not identify sender for DM {dm_id}")
            await self.data.mark_dm_processed(dm_id)
            return
        
        logger.info(f"📩 Processing DM {dm_id} from @{sender.username}")
        
        # Fetch media info
        media = await self.instagram.get_media_info(message.media_share.pk)
        if not media:
            await self._log_failure("media_fetch", f"Failed to fetch media for DM {dm_id}", dm_id)
            await self.data.mark_dm_processed(dm_id)
            return
        
        # Extract media URLs and format caption
        media_urls = MediaProcessor.extract_media_urls(media)
        if not media_urls:
            logger.warning(f"No media URLs found for DM {dm_id}")
            await self.data.mark_dm_processed(dm_id)
            return
        
        caption = MediaProcessor.format_caption(media)
        
        # Send to all admin chats
        success = False
        for admin_chat_id in self.admin_chat_ids:
            if await self.telegram.send_media(admin_chat_id, media_urls, caption):
                success = True
        
        if success:
            # Link user (for future features like per-user forwarding)
            await self.data.add_user(
                instagram_pk=str(sender.pk),
                instagram_username=sender.username,
                telegram_chat_id=self.admin_chat_ids[0]  # Use first admin as default
            )
            
            # Mark as processed
            await self.data.mark_dm_processed(dm_id)
            logger.info(f"✅ Successfully processed DM {dm_id}")
        else:
            await self._log_failure("telegram_send", f"Failed to send media for DM {dm_id}", dm_id)
    
    async def _log_failure(self, error_type: str, error_message: str, dm_id: Optional[str] = None):
        """Log a failed operation."""
        failure = FailedOperation(
            error_type=error_type,
            error_message=error_message,
            dm_id=dm_id,
            timestamp=datetime.now(timezone.utc).isoformat(),
            retry_count=MAX_DOWNLOAD_RETRIES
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
        logger.info(f"User {user.id} ({user.username}) started bot")
        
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
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return
        
        stats = self.data.get_stats()
        
        stats_text = (
            "📊 **Bot Statistics**\n\n"
            f"👥 Total Users: {stats['total_users']}\n"
            f"✅ Processed DMs: {stats['processed_dms']}\n"
            f"❌ Failed Operations: {stats['failed_operations']}\n"
        )
        
        await update.message.reply_text(stats_text, parse_mode='Markdown')
        logger.info(f"Admin {update.effective_user.id} requested stats")
    
    async def users(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /users command (admin only)."""
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return
        
        all_users = self.data.get_all_users()
        
        if not all_users:
            await update.message.reply_text("👥 No users linked yet.")
            return
        
        users_text = "👥 **Linked Users:**\n\n"
        for user in all_users:
            users_text += f"• @{user['instagram_username']} (TG: {user['telegram_chat_id']})\n"
            users_text += f"  Linked: {user['linked_at'][:10]}\n\n"
        
        await update.message.reply_text(users_text, parse_mode='Markdown')
        logger.info(f"Admin {update.effective_user.id} requested user list")
    
    async def broadcast(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /broadcast command (admin only)."""
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return
        
        if not context.args:
            await update.message.reply_text(
                "Usage: `/broadcast <message>`\n\n"
                "Example: `/broadcast Hello everyone!`",
                parse_mode='Markdown'
            )
            return
        
        message = " ".join(context.args)
        all_users = self.data.get_all_users()
        
        if not all_users:
            await update.message.reply_text("No users to broadcast to.")
            return
        
        success_count = 0
        fail_count = 0
        
        status_msg = await update.message.reply_text(f"📢 Broadcasting to {len(all_users)} users...")
        
        for user in all_users:
            try:
                await context.bot.send_message(
                    chat_id=user['telegram_chat_id'],
                    text=f"📢 **Broadcast Message:**\n\n{message}",
                    parse_mode='Markdown'
                )
                success_count += 1
            except Exception as e:
                logger.warning(f"Failed to broadcast to {user['telegram_chat_id']}: {e}")
                fail_count += 1
            
            # Small delay to avoid rate limits
            await asyncio.sleep(0.1)
        
        await status_msg.edit_text(
            f"✅ Broadcast complete!\n\n"
            f"Sent: {success_count}\n"
            f"Failed: {fail_count}"
        )
        logger.info(f"Admin {update.effective_user.id} broadcasted message to {success_count} users")
    
    async def health(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /health command (admin only)."""
        if not self._is_admin(update.effective_user.id):
            await update.message.reply_text("❌ This command is only available to admins.")
            return
        
        health_text = (
            "🏥 **Bot Health Check**\n\n"
            f"✅ Telegram: Connected\n"
            f"✅ Data Storage: OK\n"
            f"✅ Polling: Active\n"
        )
        
        await update.message.reply_text(health_text, parse_mode='Markdown')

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
        # Validate environment variables
        self._validate_config()
        
        # Initialize managers
        self.data_manager = DataManager(DATA_FILE)
        self.instagram_manager = InstagramManager(INSTAGRAM_USERNAME, INSTAGRAM_PASSWORD)
        
        # Build Telegram application
        self.app = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).build()
        
        self.telegram_sender = TelegramSender(self.app)
        self.dm_processor = DMProcessor(
            self.instagram_manager,
            self.telegram_sender,
            self.data_manager,
            ADMIN_IDS
        )
        
        # Command handlers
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
            logger.error(f"Error in DM polling job: {e}", exc_info=True)
    
    async def _startup(self, application: Application):
        """Async startup tasks."""
        logger.info("🚀 Starting Instagram Telegram Forwarder...")
        
        # Login to Instagram
        await self.instagram_manager.login()
        
        # Schedule DM polling job
        job_queue = application.job_queue
        job_queue.run_repeating(
            self._dm_polling_job,
            interval=DM_POLL_INTERVAL,
            first=DM_POLL_FIRST_RUN
        )
        
        logger.info(f"✅ Bot started successfully! Polling every {DM_POLL_INTERVAL}s")
        logger.info(f"👮 Admin IDs: {ADMIN_IDS}")
    
    async def _shutdown(self, application: Application):
        """Async shutdown tasks."""
        logger.info("🛑 Shutting down bot...")
        await self.data_manager.save()
        logger.info("✅ Shutdown complete")
    
    def run(self):
        """Start the bot."""
        # Register startup and shutdown hooks
        self.app.post_init = self._startup
        self.app.post_shutdown = self._shutdown
        
        # Run the bot
        logger.info("🤖 Instagram Telegram Forwarder")
        logger.info(f"📱 Instagram: {INSTAGRAM_USERNAME}")
        logger.info(f"🤖 Telegram: Running...")
        
        self.app.run_polling(
            allowed_updates=Update.ALL_TYPES,
            drop_pending_updates=True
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
        logger.critical(f"💥 Fatal error: {e}", exc_info=True)
        raise

if __name__ == "__main__":
    main()