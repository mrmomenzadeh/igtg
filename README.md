# Instagram to Telegram DM Forwarder

A bot that monitors Instagram DMs and forwards shared media (photos, videos, reels, stories, albums) to Telegram.

> For educational purposes only. Use in accordance with Instagram's Terms of Service and applicable law.

## Requirements

- Python 3.11+
- A Telegram bot token (from [@BotFather](https://t.me/BotFather)) and your numeric Telegram user ID
- An Instagram account

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your TELEGRAM_BOT_TOKEN, ADMIN_IDS, INSTAGRAM_USERNAME and INSTAGRAM_PASSWORD
python -u bot.py
```

`ADMIN_IDS` is a comma-separated list of numeric Telegram user IDs; non-numeric entries are ignored.

## Docker

```bash
cp .env.example .env
# Edit .env with your credentials
docker compose up -d --build
```

Persistent state (`data.json`, `instagram_settings.json`, `bot.log`) is stored in `./data`.

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | required | Telegram bot token |
| `ADMIN_IDS` | required | Comma-separated Telegram admin user IDs |
| `INSTAGRAM_USERNAME` | required | Instagram login |
| `INSTAGRAM_PASSWORD` | required | Instagram password |
| `DM_POLL_INTERVAL` | `30` | Seconds between DM polls |
| `DATA_DIR` | `data` | Directory for state, session and logs |

## Commands (admins only)

- `/start` — welcome message and command list
- `/stats` — processed DMs, linked users and failure counts
- `/users` — list linked Instagram users
- `/broadcast <message>` — send a message to all linked users
- `/health` — health check

## Tests

```bash
python -m unittest discover -s tests -v
```
