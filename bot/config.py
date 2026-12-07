import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Load .env file from candidate directories (handles Colab /content paths)
ROOT_DIR = Path(__file__).resolve().parent.parent
for env_candidate in [
    ROOT_DIR / ".env",
    Path.cwd() / ".env",
    Path("/content/timepaas-bot/.env"),
    Path("/content/.env")
]:
    if env_candidate.exists():
        load_dotenv(env_candidate, override=True)

# Telegram API, Bot Token & Session Strings
API_ID = os.getenv("API_ID")
API_HASH = os.getenv("API_HASH")
BOT_TOKEN = os.getenv("BOT_TOKEN")
SESSION_STRING = os.getenv("SESSION_STRING", "").strip().strip('"\'')
USER_SESSION_STRING = os.getenv("USER_SESSION_STRING", "").strip().strip('"\'')
HYBRID_LEECH = os.getenv("HYBRID_LEECH", "true").strip().lower() in ("1", "true", "yes", "on")
TELEGRAM_DC_ID = int(os.getenv("TELEGRAM_DC_ID", "5"))

if API_ID:
    try:
        API_ID = int(API_ID)
    except ValueError:
        API_ID = None

# Admin & Authorized Users (set of ints)
raw_admins = os.getenv("ADMIN_IDS", "")
ADMIN_IDS = set()
for item in raw_admins.replace(";", ",").split(","):
    clean_item = item.strip()
    if clean_item.isdigit():
        ADMIN_IDS.add(int(clean_item))

# Concurrency & Queue Configuration
MAX_CONCURRENT_TASKS = int(os.getenv("MAX_CONCURRENT_TASKS", "8"))
MAX_USER_TASKS = int(os.getenv("MAX_USER_TASKS", "50"))
PROGRESS_UPDATE_INTERVAL = float(os.getenv("PROGRESS_UPDATE_INTERVAL", "4.0"))
MIN_FREE_DISK_GB = float(os.getenv("MIN_FREE_DISK_GB", "3.0"))
ARIA2_CONNECTIONS = int(os.getenv("ARIA2_CONNECTIONS", "16"))
ARIA2_RPC_PORT = int(os.getenv("ARIA2_RPC_PORT", "6800"))
ARIA2_RPC_SECRET = os.getenv("ARIA2_RPC_SECRET", "").strip()
ALBUM_CONCURRENT_DOWNLOADS = int(os.getenv("ALBUM_CONCURRENT_DOWNLOADS", "8"))

# Optional Cookies File for yt-dlp (Instagram, restricted YouTube, TikTok, X)
COOKIES_FILE = None
for candidate_cookie in [
    ROOT_DIR / "cookies.txt",
    Path.cwd() / "cookies.txt",
    Path("/content/timepaas-bot/cookies.txt"),
    Path("/content/cookies.txt")
]:
    if candidate_cookie.exists() and candidate_cookie.stat().st_size > 0:
        COOKIES_FILE = str(candidate_cookie.resolve())
        break

# Dump Channel / Group Configuration (Option B Relay)
raw_dump = (os.getenv("DUMP_CHANNEL_ID") or "-1003736765994").strip().strip('"\'')
DUMP_CHANNEL_ID = None
if raw_dump and raw_dump.lower() not in ("none", "false", "0", "disabled"):
    try:
        DUMP_CHANNEL_ID = int(raw_dump)
    except ValueError:
        DUMP_CHANNEL_ID = raw_dump

# Paths & Directories
DOWNLOAD_DIR = ROOT_DIR / os.getenv("DOWNLOAD_DIR", "downloads")
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

TEMP_DIR = ROOT_DIR / "temp"
TEMP_DIR.mkdir(parents=True, exist_ok=True)

EXTRACT_DIR = ROOT_DIR / "extracted"
EXTRACT_DIR.mkdir(parents=True, exist_ok=True)

DATABASE_PATH = ROOT_DIR / "bot_database.db"

# 1.95 GiB default limit for standard Bot API uploads, 3.90 GiB when Premium user session is active
MAX_SPLIT_SIZE_BYTES = int(1.95 * 1024 * 1024 * 1024)
PREMIUM_SPLIT_SIZE_BYTES = int(3.90 * 1024 * 1024 * 1024)

# Optional Streamtape API Credentials
STREAMTAPE_LOGIN = os.getenv("STREAMTAPE_LOGIN", "").strip().strip('"\'')
STREAMTAPE_KEY = os.getenv("STREAMTAPE_KEY", "").strip().strip('"\'')

# Optional Video Host API Credentials (Lplaygo / Streamfiles)
LPLAYGO_KEY = os.getenv("LPLAYGO_KEY", "3508922dv7twvtfbj0q2x").strip().strip('"\'')
STREAMFILE_KEY = os.getenv("STREAMFILE_KEY", "409lf0av15iqtzjr14").strip().strip('"\'')

# Headers for browser spoofing
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/128.0.0.0 Safari/537.36"
)
