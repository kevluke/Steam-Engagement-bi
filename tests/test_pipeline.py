"""Automated data quality, dimensional model, reconciliation, and idempotency tests."""

from __future__ import annotations

import json

import duckdb
import pytest

from src.pipeline.build_gold import build_gold
from src.pipeline.config import (
    BRONZE_GAMES,
    BRONZE_MANIFEST,
    BRONZE_STEAMCHARTS,
    DASHBOARD_DIR,
    GOLD_DIR,
    QUARANTINE_GAMES,
    QUARANTINE_STEAMCHARTS,
    SILVER_GAMES,
    SILVER_STEAMCHARTS,
)


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect()
    yield c
    c.close()


def test_bronze_exists_and_manifest_recorded():
    assert BRONZE_STEAMCHARTS.exists()
    assert BRONZE_GAMES.exists()
    assert BRONZE_MANIFEST.exists()
    manifest = json.loads(BRONZE_MANIFEST.read_text(encoding="utf-8"))
    assert "steamcharts" in manifest["files"]
    assert "games" in manifest["files"]
    assert len(manifest["files"]["steamcharts"]["sha256"]) == 64
    assert len(manifest["files"]["games"]["sha256"]) == 64


def test_steamcharts_row_reconciliation(con):
    bronze = con.execute(
        f"SELECT COUNT(*) FROM read_csv('{BRONZE_STEAMCHARTS.as_posix()}', auto_detect=true, all_varchar=true)"
    ).fetchone()[0]
    silver = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_STEAMCHARTS.as_posix()}')"
    ).fetchone()[0]
    quar = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_STEAMCHARTS.as_posix()}')"
    ).fetchone()[0]
    dq_dups = con.execute(
        f"SELECT row_count FROM read_parquet('{(GOLD_DIR / 'data_quality_report.parquet').as_posix()}') "
        "WHERE dataset='steamcharts' AND metric='duplicates_removed'"
    ).fetchone()[0]
    assert quar + dq_dups + silver == bronze


def test_games_row_reconciliation(con):
    bronze = con.execute(
        f"SELECT COUNT(*) FROM read_csv('{BRONZE_GAMES.as_posix()}', auto_detect=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false)"
    ).fetchone()[0]
    silver = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_GAMES.as_posix()}')"
    ).fetchone()[0]
    quar = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_GAMES.as_posix()}')"
    ).fetchone()[0]
    dq_dups = con.execute(
        f"SELECT row_count FROM read_parquet('{(GOLD_DIR / 'data_quality_report.parquet').as_posix()}') "
        "WHERE dataset='games_catalog' AND metric='duplicates_removed'"
    ).fetchone()[0]
    assert quar + dq_dups + silver == bronze


def test_quarantine_records_always_have_reasons(con):
    for qpath in (QUARANTINE_STEAMCHARTS, QUARANTINE_GAMES):
        missing = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{qpath.as_posix()}') "
            "WHERE quarantine_reason IS NULL OR trim(quarantine_reason) = ''"
        ).fetchone()[0]
        assert missing == 0


def test_fact_grain_uniqueness(con):
    fact = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    total, distinct_grain = con.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT (game_key, date_key)) FROM read_parquet('{fact}')"
    ).fetchone()
    assert total > 0
    assert total == distinct_grain


def test_no_null_or_orphan_foreign_keys(con):
    fact = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    checks = [
        ("date_key", "dim_date.parquet"),
        ("game_key", "dim_game.parquet"),
        ("genre_key", "dim_genre.parquet"),
        ("price_tier_key", "dim_price_tier.parquet"),
    ]
    for fk, dim_file in checks:
        dim_p = (GOLD_DIR / dim_file).as_posix()
        nulls = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{fact}') WHERE {fk} IS NULL"
        ).fetchone()[0]
        assert nulls == 0, f"Found NULL {fk} in fact_monthly_players"

        orphans = con.execute(f"""
            SELECT COUNT(*)
            FROM read_parquet('{fact}') f
            LEFT JOIN read_parquet('{dim_p}') d ON f.{fk} = d.{fk}
            WHERE d.{fk} IS NULL
        """).fetchone()[0]
        assert orphans == 0, f"Found {orphans} orphan {fk} values not in {dim_file}"


def test_silver_to_gold_exact_metric_reconciliation(con):
    silver_p = SILVER_STEAMCHARTS.as_posix()
    fact_p = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    s_cnt, s_avg, s_peak = con.execute(
        f"SELECT COUNT(*), ROUND(SUM(avg_players), 2), SUM(peak_players) FROM read_parquet('{silver_p}')"
    ).fetchone()
    g_cnt, g_avg, g_peak = con.execute(
        f"SELECT COUNT(*), ROUND(SUM(avg_players), 2), SUM(peak_players) FROM read_parquet('{fact_p}')"
    ).fetchone()
    assert s_cnt == g_cnt
    assert abs(s_avg - g_avg) < 0.01
    assert s_peak == g_peak


def test_gold_reconciliation_audit_all_passed(con):
    audit_p = (GOLD_DIR / "gold_reconciliation_audit.parquet").as_posix()
    failed = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{audit_p}') WHERE NOT passed"
    ).fetchone()[0]
    assert failed == 0


def test_gold_build_is_idempotent():
    res1 = build_gold()
    res2 = build_gold()
    assert res1["reconciliation"]["gold_rows"] == res2["reconciliation"]["gold_rows"]
    assert res1["reconciliation"]["sum_avg_players"] == res2["reconciliation"]["sum_avg_players"]
    assert res1["reconciliation"]["sum_peak_players"] == res2["reconciliation"]["sum_peak_players"]


def test_looker_studio_exports_reconcile_with_gold(con):
    ls_dir = DASHBOARD_DIR / "looker_studio"
    expected_files = [
        "01_monthly_kpi_summary.csv",
        "02_retention_cohorts.csv",
        "03_game_leaderboard.csv",
        "04_data_quality_report.csv",
        "05_reconciliation_audit.csv",
    ]
    for fn in expected_files:
        assert (ls_dir / fn).exists(), f"Missing Looker Studio CSV: {fn}"

    fact_p = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    ls_p = (ls_dir / "01_monthly_kpi_summary.csv").as_posix()
    f_avg, f_peak = con.execute(
        f"SELECT ROUND(SUM(avg_players), 2), SUM(peak_players) FROM read_parquet('{fact_p}')"
    ).fetchone()
    l_avg, l_peak = con.execute(
        f"SELECT ROUND(SUM(total_avg_players), 2), SUM(sum_peak_players) FROM read_csv_auto('{ls_p}')"
    ).fetchone()
    assert abs(f_avg - l_avg) < 1.0
    assert f_peak == l_peak


def test_s3_dry_run_manifest_covers_all_medallion_layers():
    from src.pipeline.sync_s3 import sync_to_s3

    res = sync_to_s3(include_bronze=True, dry_run=True)
    assert res["mode"] == "dry_run"
    assert res["bucket"] == "steam-monthly-avg-players"
    assert res["layers"]["bronze"] >= 3
    assert res["layers"]["quarantine"] == 2
    assert res["layers"]["silver"] == 2
    assert res["layers"]["gold"] >= 10
    keys = {f["s3_key"] for f in res["files"]}
    assert "bronze/manifest.json" in keys
    assert "gold/fact_monthly_players.parquet" in keys
    assert "gold/data_quality_report.parquet" in keys


