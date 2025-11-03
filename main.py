import os
import json
import time
import logging
from datetime import datetime, timezone
from instagrapi import Client
from telegram import Bot, InputMediaPhoto, InputMediaVideo
from telegram.error import TelegramError
from telegram.ext import Updater, CommandHandler
from threading import Lock
from dotenv import load_dotenv

# ----------------------------
# LOAD ENV
# ----------------------------
load_dotenv()  # for local testing

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
INSTAGRAM_USERNAME = os.getenv("INSTAGRAM_USERNAME")
INSTAGRAM_PASSWORD = os.getenv("INSTAGRAM_PASSWORD")
ADMIN_IDS = [int(x) for x in os.getenv("ADMIN_IDS","").split(",")]

MAX_DOWNLOAD_RETRIES = 3
MAX_TELEGRAM_RETRIES = 3

DATA_DIR = "data"
USERS_FILE = os.path.join(DATA_DIR, "users.json")
PROCESSED_FILE = os.path.join(DATA_DIR, "processed_dms.json")
STATS_FILE = os.path.join(DATA_DIR, "stats.json")
FAIL_LOG_FILE = os.path.join(DATA_DIR, "fail_log.json")

lock = Lock()
bot_start_time = time.time()

# ----------------------------
# HELPER FUNCTIONS
# ----------------------------
def ensure_data_files():
    os.makedirs(DATA_DIR, exist_ok=True)
    for path, default in [
        (USERS_FILE, {}),
        (PROCESSED_FILE, {}),
        (STATS_FILE, {"processed_count":0,"failed_downloads":0,"failed_sends":0,"last_update":""}),
        (FAIL_LOG_FILE, [])
    ]:
        if not os.path.exists(path):
            with open(path,"w", encoding="utf-8") as f:
                json.dump(default, f, indent=2)

def load_json(path, default):
    if not os.path.exists(path):
        return default
    with open(path,"r", encoding="utf-8") as f:
        return json.load(f)

def save_json(path, data):
    with open(path,"w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

def is_admin(user_id):
    return user_id in ADMIN_IDS

def utc_now_str():
    return datetime.now(timezone.utc).isoformat()

# ----------------------------
# TELEGRAM BOT
# ----------------------------
bot = Bot(token=TELEGRAM_TOKEN)
updater = Updater(token=TELEGRAM_TOKEN, use_context=True)
dispatcher = updater.dispatcher

# ----------------------------
# INSTAGRAM CLIENT
# ----------------------------
ig_client = Client()
ig_client.login(INSTAGRAM_USERNAME, INSTAGRAM_PASSWORD)

# ----------------------------
# CORE FUNCTIONS
# ----------------------------
def download_media(url, retries=MAX_DOWNLOAD_RETRIES):
    for attempt in range(1, retries+1):
        try:
            filename = ig_client.media_download(url)
            return filename
        except Exception as e:
            logging.warning(f"Download attempt {attempt} failed: {e}")
            time.sleep(2)
    return None

def send_telegram(chat_id, media_paths, caption, retries=MAX_TELEGRAM_RETRIES):
    for attempt in range(1, retries+1):
        try:
            if len(media_paths) == 1:
                path = media_paths[0]
                if path.endswith((".mp4",".mov")):
                    bot.send_video(chat_id=chat_id, video=open(path,"rb"), caption=caption)
                else:
                    bot.send_photo(chat_id=chat_id, photo=open(path,"rb"), caption=caption)
            else:
                media_group = []
                for path in media_paths:
                    if path.endswith((".mp4",".mov")):
                        media_group.append(InputMediaVideo(open(path,"rb")))
                    else:
                        media_group.append(InputMediaPhoto(open(path,"rb")))
                bot.send_media_group(chat_id=chat_id, media=media_group)
            return True
        except TelegramError as e:
            logging.warning(f"Telegram send attempt {attempt} failed: {e}")
            time.sleep(2)
    return False

def process_inbox():
    ensure_data_files()
    processed = load_json(PROCESSED_FILE, {})
    fail_log = load_json(FAIL_LOG_FILE, [])

    inbox = ig_client.direct_v2_inbox()
    threads = inbox["inbox"]["threads"]
    users_data = load_json(USERS_FILE, {})

    for thread in threads:
        for item in thread["items"]:
            dm_id = item["item_id"]
            sender_id = thread.get("inviter_id") or item.get("user_id")
            telegram_chat_id = users_data.get(str(sender_id), {}).get("telegram_id")
            if not telegram_chat_id:
                continue  # Skip if sender not linked to Telegram

            if dm_id in processed:
                continue

            # Only process messages with media
            if "media_share" not in item:
                continue

            media_item = item["media_share"]
            media_paths = []

            # Handle albums
            if "carousel_media" in media_item:
                for m in media_item["carousel_media"]:
                    url = m.get("video_versions",[{}])[0].get("url") or \
                          m["image_versions2"]["candidates"][0]["url"]
                    path = download_media(url)
                    if not path:
                        fail_log.append({
                            "timestamp": utc_now_str(),
                            "type": "download",
                            "post_id": dm_id,
                            "error": "Download failed after retries",
                            "media_url": url
                        })
                        save_json(FAIL_LOG_FILE, fail_log)
                        continue
                    media_paths.append(path)
            else:
                url = media_item.get("video_versions",[{}])[0].get("url") or \
                      media_item["image_versions2"]["candidates"][0]["url"]
                path = download_media(url)
                if not path:
                    fail_log.append({
                        "timestamp": utc_now_str(),
                        "type": "download",
                        "post_id": dm_id,
                        "error": "Download failed after retries",
                        "media_url": url
                    })
                    save_json(FAIL_LOG_FILE, fail_log)
                    continue
                media_paths.append(path)

            # Build caption
            caption_text = f"{media_item.get('caption_text','')}\n\n"
            hashtags = ' '.join([tag for tag in (media_item.get('caption_text','').split() if media_item.get('caption_text') else []) if tag.startswith('#')])
            caption_text += f"{hashtags}\n\nUTC: {media_item['taken_at']}\n\n@{media_item['user']['username']}\n\nhttps://www.instagram.com/p/{media_item['code']}/"

            # Send to Telegram
            success = send_telegram(telegram_chat_id, media_paths, caption_text)
            if not success:
                fail_log.append({
                    "timestamp": utc_now_str(),
                    "type": "telegram_send",
                    "post_id": dm_id,
                    "error": "Telegram send failed after retries",
                    "media_urls": [m.get("image_versions2",{}).get("candidates",[{}])[0].get("url") for m in media_item.get("carousel_media",[media_item])]
                })
                save_json(FAIL_LOG_FILE, fail_log)
                continue

            # Mark processed
            processed[dm_id] = utc_now_str()
            save_json(PROCESSED_FILE, processed)

            # Update stats
            stats = load_json(STATS_FILE, {"processed_count":0,"failed_downloads":0,"failed_sends":0,"last_update":""})
            stats["processed_count"] += 1
            stats["last_update"] = utc_now_str()
            save_json(STATS_FILE, stats)

# ----------------------------
# ADMIN COMMANDS
# ----------------------------
def cmd_stats(update, context):
    if not is_admin(update.effective_user.id):
        update.message.reply_text("❌ You’re not allowed to use this command.")
        return
    stats = load_json(STATS_FILE, {"processed_count":0,"failed_downloads":0,"failed_sends":0,"last_update":""})
    fail_log = load_json(FAIL_LOG_FILE, [])
    uptime_sec = int(time.time() - bot_start_time)
    update.message.reply_text(
        f"📊 Bot Stats:\n"
        f"Processed DMs: {stats['processed_count']}\n"
        f"Failed downloads: {len([x for x in fail_log if x['type']=='download'])}\n"
        f"Failed sends: {len([x for x in fail_log if x['type']=='telegram_send'])}\n"
        f"Last update: {stats.get('last_update','N/A')}\n"
        f"Uptime: {uptime_sec//3600}h {(uptime_sec%3600)//60}m {uptime_sec%60}s"
    )

def cmd_users(update, context):
    if not is_admin(update.effective_user.id):
        update.message.reply_text("❌ You’re not allowed to use this command.")
        return
    users = load_json(USERS_FILE, {})
    if not users:
        update.message.reply_text("No users linked yet.")
        return
    user_list = "\n".join([f"{uid}: {info.get('username','N/A')}" for uid, info in users.items()])
    update.message.reply_text(f"👥 Linked Users:\n{user_list}")

def cmd_broadcast(update, context):
    if not is_admin(update.effective_user.id):
        update.message.reply_text("❌ You’re not allowed to use this command.")
        return
    if len(context.args) == 0:
        update.message.reply_text("Usage: /broadcast Your message here")
        return
    message = " ".join(context.args)
    users = load_json(USERS_FILE, {})
    success_count = 0
    fail_count = 0
    for uid in users:
        try:
            bot.send_message(chat_id=uid, text=message)
            success_count += 1
        except TelegramError:
            fail_count += 1
    update.message.reply_text(f"Broadcast completed. ✅ Success: {success_count}, ❌ Failed: {fail_count}")

dispatcher.add_handler(CommandHandler("stats", cmd_stats))
dispatcher.add_handler(CommandHandler("users", cmd_users))
dispatcher.add_handler(CommandHandler("broadcast", cmd_broadcast, pass_args=True))

# ----------------------------
# START BOT
# ----------------------------
def main():
    ensure_data_files()
    logging.basicConfig(level=logging.INFO)
    logging.info("Bot started. Polling Telegram updates...")
    updater.start_polling()
    while True:
        try:
            process_inbox()
        except Exception as e:
            logging.error(f"Inbox processing error: {e}")
        time.sleep(5)  # Poll every 5 seconds

if __name__ == "__main__":
    main()
