import os, json, textwrap

os.makedirs("data", exist_ok=True)

# --- Data Files ---
json.dump({}, open("data/users.json", "w"))
json.dump({}, open("data/processed_dms.json", "w"))
json.dump({"processed_count":0,"failed_downloads":0,"failed_sends":0,"last_update":""}, open("data/stats.json", "w"))
json.dump([], open("data/fail_log.json", "w"))

# --- Procfile ---
with open("Procfile","w") as f:
    f.write("worker: python3 main.py\n")

# --- requirements ---
with open("requirements.txt","w") as f:
    f.write(textwrap.dedent("""\
        python-telegram-bot==20.8
        instagrapi==1.18.7
        requests
        pytz
    """))

# --- gitignore ---
with open(".gitignore","w") as f:
    f.write(textwrap.dedent("""\
        __pycache__/
        *.pyc
        .env
        data/*.lock
    """))

# --- README ---
with open("README.md", "w", encoding="utf-8") as f:
    f.write(textwrap.dedent("""\
        # Insta ↔ Telegram Bot

        Python 3.14 bot that listens to Instagram DMs and forwards posts to Telegram.
        Features: full media support, retry logic, JSON data storage, admin commands.

        ## Quick start
        ```bash
        pip install -r requirements.txt
        python main.py
        ```
        Then deploy on [Railway.app](https://railway.app).
    """))


print("✅ Project scaffold created!  Place your main.py here and push to GitHub.")
