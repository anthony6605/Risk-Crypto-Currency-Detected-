import os
from pathlib import Path

from dotenv import load_dotenv

# parents[2] walks up from src/config/settings.py to the project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

COINGECKO_BASE_URL = os.getenv(
    "COINGECKO_BASE_URL",
    "https://api.coingecko.com/api/v3",
).strip().rstrip("/")
COINGECKO_API_KEY = os.getenv("COINGECKO_API_KEY", "").strip()

DATA_DIRECTORY = PROJECT_ROOT / "data"
BRONZE_DIRECTORY = DATA_DIRECTORY / "bronze"
SILVER_DIRECTORY = DATA_DIRECTORY / "silver"
COINGECKO_BRONZE_DIR = BRONZE_DIRECTORY / "coingecko"
COINGECKO_HISTORY_BRONZE_DIR = COINGECKO_BRONZE_DIR / "history"
HISTORY_SILVER_DIR = SILVER_DIRECTORY / "history"


def create_directories():
    directories = [
        COINGECKO_HISTORY_BRONZE_DIR,
        HISTORY_SILVER_DIR,
    ]

    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)
