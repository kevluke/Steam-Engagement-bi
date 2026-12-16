"""Central configuration and relative path definitions for the Steam BI pipeline."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
QUARANTINE_DIR = DATA_DIR / "quarantine"
GOLD_DIR = DATA_DIR / "gold"
DASHBOARD_DIR = PROJECT_ROOT / "dashboard"
DOCS_DIR = PROJECT_ROOT / "docs"

DUCKDB_PATH = DATA_DIR / "steam_warehouse.duckdb"

BRONZE_STEAMCHARTS = BRONZE_DIR / "steamcharts.csv"
BRONZE_GAMES = BRONZE_DIR / "games.csv"
BRONZE_MANIFEST = BRONZE_DIR / "manifest.json"

SILVER_STEAMCHARTS = SILVER_DIR / "steamcharts_clean.parquet"
SILVER_GAMES = SILVER_DIR / "games_clean.parquet"

QUARANTINE_STEAMCHARTS = QUARANTINE_DIR / "steamcharts_quarantine.parquet"
QUARANTINE_GAMES = QUARANTINE_DIR / "games_quarantine.parquet"


def ensure_directories() -> None:
    """Create all required medallion and output directories if missing."""
    for d in (
        BRONZE_DIR,
        SILVER_DIR,
        QUARANTINE_DIR,
        GOLD_DIR,
        DASHBOARD_DIR / "previews",
        DOCS_DIR / "adr",
    ):
        d.mkdir(parents=True, exist_ok=True)
