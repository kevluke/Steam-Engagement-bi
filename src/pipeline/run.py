"""Single-command end-to-end pipeline entrypoint.

Usage:
    python -m src.pipeline.run
    python -m src.pipeline.run --steamcharts-zip path/to/archive2.zip --games-zip path/to/archive3.zip
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from src.pipeline.build_gold import build_gold
from src.pipeline.build_silver import build_silver
from src.pipeline.export_looker_studio import export_looker_studio
from src.pipeline.ingest_bronze import ingest_bronze
from src.pipeline.profile_sources import profile_sources
from src.pipeline.sync_s3 import sync_to_s3, verify_s3_with_duckdb


def run_all(
    steamcharts_zip: Path | None = None,
    games_zip: Path | None = None,
    force_bronze: bool = False,
    skip_profile: bool = False,
    sync_s3: bool = False,
    verify_s3: bool = False,
) -> dict:
    t0 = time.perf_counter()
    print("[1/5] Bronze ingestion (immutable raw snapshot)...")
    bronze_res = ingest_bronze(
        steamcharts_zip=steamcharts_zip,
        games_zip=games_zip,
        force=force_bronze,
    )

    profile_res = None
    if not skip_profile:
        print("[2/5] Profiling Bronze sources & join key coverage...")
        profile_res = profile_sources()

    print("[3/5] Running Validation, Quarantine & Silver layer...")
    silver_res = build_silver()

    print("[4/5] Building DuckDB Gold Star Schema & Parquet exports...")
    gold_res = build_gold()

    print("[5/5] Exporting Looker Studio Gold CSV marts...")
    looker_res = export_looker_studio()

    s3_sync_res = None
    if sync_s3:
        print("[Cloud] Syncing Medallion layers to AWS S3...")
        s3_sync_res = sync_to_s3(include_bronze=True, dry_run=False)

    s3_verify_res = None
    if verify_s3:
        print("[Cloud] Verifying Gold Parquet directly from AWS S3 with DuckDB...")
        s3_verify_res = verify_s3_with_duckdb()

    elapsed = round(time.perf_counter() - t0, 2)
    print(f"\nPipeline completed successfully in {elapsed}s.")
    return {
        "elapsed_seconds": elapsed,
        "bronze": bronze_res,
        "join_coverage": profile_res["join_coverage"] if profile_res else None,
        "silver": silver_res,
        "gold": gold_res,
        "looker_studio": looker_res,
        "s3_sync": s3_sync_res,
        "s3_verify": s3_verify_res,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full Steam Big Data & BI Medallion Pipeline.")
    parser.add_argument("--steamcharts-zip", type=Path, default=None)
    parser.add_argument("--games-zip", type=Path, default=None)
    parser.add_argument("--force-bronze", action="store_true")
    parser.add_argument("--skip-profile", action="store_true")
    parser.add_argument("--sync-s3", action="store_true", help="Upload changed Medallion files to AWS S3.")
    parser.add_argument("--verify-s3", action="store_true", help="Query Gold Parquet directly from S3 via DuckDB.")
    args = parser.parse_args()

    summary = run_all(
        steamcharts_zip=args.steamcharts_zip,
        games_zip=args.games_zip,
        force_bronze=args.force_bronze,
        skip_profile=args.skip_profile,
        sync_s3=args.sync_s3,
        verify_s3=args.verify_s3,
    )
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
