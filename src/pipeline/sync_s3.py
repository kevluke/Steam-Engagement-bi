"""AWS S3 Medallion Data Lake Sync & Direct DuckDB Cloud Query Verification.

Connects the local Bronze -> Quarantine/Silver -> Gold pipeline to AWS S3
(`s3://steam-monthly-avg-players/`) using IAM credentials loaded from a local
git-ignored `.env` file (or standard AWS environment variables).

Usage:
    python -m src.pipeline.sync_s3 --dry-run
    python -m src.pipeline.sync_s3 --upload
    python -m src.pipeline.sync_s3 --verify
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import List, Tuple

import duckdb

from src.pipeline.config import (
    BRONZE_DIR,
    GOLD_DIR,
    PROJECT_ROOT,
    QUARANTINE_DIR,
    SILVER_DIR,
)

MEDALLION_LAYERS: Tuple[Tuple[str, Path], ...] = (
    ("bronze", BRONZE_DIR),
    ("quarantine", QUARANTINE_DIR),
    ("silver", SILVER_DIR),
    ("gold", GOLD_DIR),
)


def _load_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    env_path = PROJECT_ROOT / ".env"
    if env_path.exists():
        load_dotenv(env_path, override=False)


def _get_aws_config() -> dict:
    _load_env()
    bucket = os.environ.get("S3_BUCKET", "steam-monthly-avg-players").strip()
    region = os.environ.get("AWS_DEFAULT_REGION", "eu-central-1").strip() or "us-east-1"
    key_id = os.environ.get("AWS_ACCESS_KEY_ID", "").strip()
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip()
    return {
        "bucket": bucket,
        "region": region,
        "access_key_id": key_id,
        "secret_access_key": secret,
    }


def _require_real_credentials(cfg: dict) -> None:
    if (
        not cfg["access_key_id"]
        or not cfg["secret_access_key"]
        or "REPLACE_WITH" in cfg["access_key_id"]
        or "REPLACE_WITH" in cfg["secret_access_key"]
    ):
        raise RuntimeError(
            "AWS credentials not configured yet. Open `.env` in the project root and "
            "paste your real AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, and AWS_DEFAULT_REGION."
        )


def collect_medallion_manifest(include_bronze: bool = True) -> List[dict]:
    """Return all local Medallion files mapped to their target S3 keys."""
    items: List[dict] = []
    for prefix, folder in MEDALLION_LAYERS:
        if prefix == "bronze" and not include_bronze:
            continue
        if not folder.exists():
            continue
        for fp in sorted(folder.iterdir()):
            if fp.is_file() and not fp.name.startswith("."):
                items.append(
                    {
                        "layer": prefix,
                        "local_path": str(fp),
                        "s3_key": f"{prefix}/{fp.name}",
                        "size_bytes": fp.stat().st_size,
                    }
                )
    return items


def sync_to_s3(include_bronze: bool = True, dry_run: bool = False) -> dict:
    """Upload Medallion files to AWS S3, skipping objects already present with identical size."""
    cfg = _get_aws_config()
    manifest = collect_medallion_manifest(include_bronze=include_bronze)

    if dry_run:
        total_mb = round(sum(x["size_bytes"] for x in manifest) / 1e6, 2)
        return {
            "mode": "dry_run",
            "bucket": cfg["bucket"],
            "region": cfg["region"],
            "file_count": len(manifest),
            "total_mb": total_mb,
            "layers": {
                layer: sum(1 for x in manifest if x["layer"] == layer)
                for layer, _ in MEDALLION_LAYERS
            },
            "files": [{"s3_key": x["s3_key"], "size_bytes": x["size_bytes"]} for x in manifest],
        }

    _require_real_credentials(cfg)
    import boto3

    s3 = boto3.client(
        "s3",
        region_name=cfg["region"],
        aws_access_key_id=cfg["access_key_id"],
        aws_secret_access_key=cfg["secret_access_key"],
    )

    # Index existing objects so unchanged files (like 534 MB bronze/games.csv) are skipped cleanly
    existing: dict[str, int] = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=cfg["bucket"]):
        for obj in page.get("Contents", []):
            existing[obj["Key"]] = obj["Size"]

    uploaded, skipped = [], []
    for item in manifest:
        key = item["s3_key"]
        if existing.get(key) == item["size_bytes"]:
            skipped.append(key)
            continue
        s3.upload_file(item["local_path"], cfg["bucket"], key)
        uploaded.append(key)

    return {
        "mode": "upload",
        "bucket": cfg["bucket"],
        "region": cfg["region"],
        "uploaded_count": len(uploaded),
        "skipped_unchanged_count": len(skipped),
        "uploaded_keys": uploaded,
        "skipped_keys": skipped,
    }


def verify_s3_with_duckdb() -> dict:
    """Query Gold Parquet directly from AWS S3 using DuckDB httpfs (separation of storage & compute)."""
    cfg = _get_aws_config()
    _require_real_credentials(cfg)

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        """
        CREATE OR REPLACE SECRET s3_steam (
            TYPE S3,
            KEY_ID ?,
            SECRET ?,
            REGION ?
        )
        """,
        [cfg["access_key_id"], cfg["secret_access_key"], cfg["region"]],
    )

    s3_fact = f"s3://{cfg['bucket']}/gold/fact_monthly_players.parquet"
    s3_audit = f"s3://{cfg['bucket']}/gold/gold_reconciliation_audit.parquet"

    s3_rows, s3_avg_sum, s3_peak_sum = con.execute(
        f"SELECT COUNT(*), ROUND(SUM(avg_players), 2), SUM(peak_players) FROM read_parquet('{s3_fact}')"
    ).fetchone()
    failed_audit = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{s3_audit}') WHERE NOT passed"
    ).fetchone()[0]

    local_fact = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    l_rows, l_avg_sum, l_peak_sum = con.execute(
        f"SELECT COUNT(*), ROUND(SUM(avg_players), 2), SUM(peak_players) FROM read_parquet('{local_fact}')"
    ).fetchone()

    con.close()

    matches_local = (
        s3_rows == l_rows
        and abs(s3_avg_sum - l_avg_sum) < 0.01
        and s3_peak_sum == l_peak_sum
        and failed_audit == 0
    )
    assert matches_local, (
        f"S3 Gold mismatch vs local: S3=({s3_rows}, {s3_avg_sum}, {s3_peak_sum}) "
        f"vs Local=({l_rows}, {l_avg_sum}, {l_peak_sum})"
    )

    return {
        "mode": "duckdb_direct_s3_verify",
        "s3_uri": s3_fact,
        "region": cfg["region"],
        "s3_fact_rows": int(s3_rows),
        "s3_sum_avg_players": float(s3_avg_sum),
        "s3_sum_peak_players": int(s3_peak_sum),
        "failed_audit_checks": int(failed_audit),
        "reconciles_with_local_gold": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync & verify Medallion layers on AWS S3.")
    parser.add_argument("--dry-run", action="store_true", help="List S3 upload manifest without network calls.")
    parser.add_argument("--upload", action="store_true", help="Sync local Medallion layers to S3.")
    parser.add_argument("--verify", action="store_true", help="Query Gold Parquet directly from S3 with DuckDB.")
    parser.add_argument("--skip-bronze", action="store_true", help="Skip uploading bronze/ during --upload.")
    args = parser.parse_args()

    out = {}
    if args.dry_run or (not args.upload and not args.verify):
        out["dry_run"] = sync_to_s3(include_bronze=not args.skip_bronze, dry_run=True)
    if args.upload:
        out["upload"] = sync_to_s3(include_bronze=not args.skip_bronze, dry_run=False)
    if args.verify:
        out["verify"] = verify_s3_with_duckdb()

    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
