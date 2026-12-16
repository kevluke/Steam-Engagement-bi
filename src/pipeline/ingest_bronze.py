"""Step 2: Bronze Layer Ingestion.

Extracts raw SteamCharts and Steam Games CSV files into data/bronze/ without
modification. Bronze is strictly read-only once populated so downstream Silver
and Gold layers can be re-run deterministically at any time.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from src.pipeline.config import (
    BRONZE_DIR,
    BRONZE_GAMES,
    BRONZE_MANIFEST,
    BRONZE_STEAMCHARTS,
    ensure_directories,
)


def _sha256(path: Path, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(chunk_size):
            h.update(chunk)
    return h.hexdigest()


def _extract_member(zip_path: Path, member_name: str, dest: Path, force: bool = False) -> dict:
    """Extract a single file from a zip archive into Bronze without modifying bytes."""
    if dest.exists() and not force:
        return {
            "file": dest.name,
            "status": "skipped_existing_immutable",
            "size_bytes": dest.stat().st_size,
            "sha256": _sha256(dest),
        }

    with zipfile.ZipFile(zip_path, "r") as zf:
        if member_name not in zf.namelist():
            raise FileNotFoundError(f"'{member_name}' not found inside {zip_path}")
        with zf.open(member_name) as src, dest.open("wb") as out:
            shutil.copyfileobj(src, out, length=1024 * 1024)

    return {
        "file": dest.name,
        "status": "extracted",
        "source_archive": zip_path.name,
        "size_bytes": dest.stat().st_size,
        "sha256": _sha256(dest),
    }


def ingest_bronze(
    steamcharts_zip: Optional[Path] = None,
    games_zip: Optional[Path] = None,
    force: bool = False,
) -> dict:
    """Ensure both raw datasets exist untouched in data/bronze/ and write manifest.json."""
    ensure_directories()

    results = {}

    if BRONZE_STEAMCHARTS.exists() and not force:
        results["steamcharts"] = {
            "file": BRONZE_STEAMCHARTS.name,
            "status": "existing_immutable",
            "size_bytes": BRONZE_STEAMCHARTS.stat().st_size,
            "sha256": _sha256(BRONZE_STEAMCHARTS),
        }
    elif steamcharts_zip is not None:
        results["steamcharts"] = _extract_member(
            Path(steamcharts_zip), "steamcharts.csv", BRONZE_STEAMCHARTS, force=force
        )
    else:
        raise FileNotFoundError(
            f"Missing {BRONZE_STEAMCHARTS}. Provide --steamcharts-zip on first run."
        )

    if BRONZE_GAMES.exists() and not force:
        results["games"] = {
            "file": BRONZE_GAMES.name,
            "status": "existing_immutable",
            "size_bytes": BRONZE_GAMES.stat().st_size,
            "sha256": _sha256(BRONZE_GAMES),
        }
    elif games_zip is not None:
        results["games"] = _extract_member(
            Path(games_zip), "games.csv", BRONZE_GAMES, force=force
        )
    else:
        raise FileNotFoundError(
            f"Missing {BRONZE_GAMES}. Provide --games-zip on first run."
        )

    manifest = {
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "bronze_policy": "Immutable raw snapshot. Downstream jobs read only; never overwrite.",
        "files": results,
    }
    BRONZE_MANIFEST.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingest raw Steam archives into Bronze layer.")
    parser.add_argument("--steamcharts-zip", type=Path, default=None)
    parser.add_argument("--games-zip", type=Path, default=None)
    parser.add_argument("--force", action="store_true", help="Re-extract even if Bronze files exist.")
    args = parser.parse_args()

    info = ingest_bronze(
        steamcharts_zip=args.steamcharts_zip,
        games_zip=args.games_zip,
        force=args.force,
    )
    print(json.dumps(info, indent=2))
