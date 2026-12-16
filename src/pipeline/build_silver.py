"""Step 4: Validation, Quarantine & Silver Layer.

Reads immutable Bronze CSVs with DuckDB, applies explicit data-quality rules,
separates failed rows with `failed_rules` reasons into data/quarantine/,
deduplicates valid rows into clean typed Parquet files in data/silver/,
asserts strict reconciliation (bronze = quarantined + duplicates + silver),
and exports an automated Data Quality Report (CSV, Parquet, and Markdown).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import duckdb
import pandas as pd

from src.pipeline.config import (
    BRONZE_GAMES,
    BRONZE_STEAMCHARTS,
    GOLD_DIR,
    QUARANTINE_GAMES,
    QUARANTINE_STEAMCHARTS,
    SILVER_GAMES,
    SILVER_STEAMCHARTS,
    ensure_directories,
)

STEAMCHARTS_RULE_DIMS = {
    "valid_appid": "Completeness / Validity",
    "valid_month": "Validity",
    "month_in_range": "Timeliness",
    "positive_avg_players": "Validity (Active Floor)",
    "positive_peak_players": "Validity (Active Floor)",
    "avg_le_peak": "Consistency",
    "name_present": "Completeness",
}

GAMES_RULE_DIMS = {
    "valid_appid": "Completeness / Validity",
    "name_present": "Completeness",
    "valid_price": "Validity",
    "plausible_price": "Accuracy (Outlier Cap <= $200)",
    "non_playtest_release": "Scope (Commercial Releases)",
    "valid_release_date": "Validity",
    "non_negative_reviews": "Validity",
}


def _sql_path(p) -> str:
    return str(p).replace("\\", "/")


def build_silver() -> dict:
    """Run Bronze -> Quarantine + Silver for both datasets and generate Data Quality Report."""
    ensure_directories()
    batch_ts = datetime.now(timezone.utc).isoformat()
    con = duckdb.connect()

    sc_bronze_p = _sql_path(BRONZE_STEAMCHARTS)
    gm_bronze_p = _sql_path(BRONZE_GAMES)
    sc_silver_p = _sql_path(SILVER_STEAMCHARTS)
    gm_silver_p = _sql_path(SILVER_GAMES)
    sc_quar_p = _sql_path(QUARANTINE_STEAMCHARTS)
    gm_quar_p = _sql_path(QUARANTINE_GAMES)

    # ------------------------------------------------------------------
    # 1. STEAMCHARTS: Bronze -> Validated -> Quarantine + Deduplicated Silver
    # ------------------------------------------------------------------
    con.execute(f"""
        CREATE TEMP TABLE sc_bronze AS
        SELECT * FROM read_csv('{sc_bronze_p}', auto_detect=true, all_varchar=true)
    """)

    con.execute("""
        CREATE TEMP TABLE sc_validated AS
        SELECT
            try_cast(trim(steam_appid) AS BIGINT) AS steam_appid,
            trim(name) AS game_name_sc,
            trim(month) AS raw_month,
            CAST(try_strptime(trim(month), '%b-%y') AS DATE) AS activity_month,
            try_cast(trim(avg_players) AS DOUBLE) AS avg_players,
            CASE WHEN trim(gain) = '-' THEN NULL ELSE try_cast(trim(gain) AS DOUBLE) END AS player_gain,
            (trim(gain) = '-') AS is_initial_tracking_month,
            try_cast(trim(gain_percent) AS DOUBLE) AS mom_gain_pct,
            try_cast(trim(peak_players) AS BIGINT) AS peak_players,
            [r FOR r IN [
                CASE WHEN NOT coalesce(try_cast(trim(steam_appid) AS BIGINT) > 0, false) THEN 'valid_appid' END,
                CASE WHEN try_strptime(trim(month), '%b-%y') IS NULL THEN 'valid_month' END,
                CASE WHEN NOT coalesce(
                    CAST(try_strptime(trim(month), '%b-%y') AS DATE) BETWEEN DATE '2012-07-01' AND DATE '2025-12-31',
                    false
                ) THEN 'month_in_range' END,
                CASE WHEN NOT coalesce(try_cast(trim(avg_players) AS DOUBLE) > 0, false) THEN 'positive_avg_players' END,
                CASE WHEN NOT coalesce(try_cast(trim(peak_players) AS BIGINT) > 0, false) THEN 'positive_peak_players' END,
                CASE WHEN NOT coalesce(
                    try_cast(trim(avg_players) AS DOUBLE) <= try_cast(trim(peak_players) AS BIGINT),
                    false
                ) THEN 'avg_le_peak' END,
                CASE WHEN NULLIF(trim(name), '') IS NULL THEN 'name_present' END
            ] IF r IS NOT NULL] AS failed_rules
        FROM sc_bronze
    """)

    con.execute(f"""
        CREATE TEMP TABLE sc_quarantine AS
        SELECT
            *,
            array_to_string(failed_rules, '; ') AS quarantine_reason,
            '{batch_ts}' AS quarantined_at_utc
        FROM sc_validated
        WHERE len(failed_rules) > 0
    """)

    con.execute("""
        CREATE TEMP TABLE sc_passed_pre_dedup AS
        SELECT
            steam_appid,
            game_name_sc,
            activity_month,
            avg_players,
            player_gain,
            is_initial_tracking_month,
            mom_gain_pct,
            peak_players
        FROM sc_validated
        WHERE len(failed_rules) = 0
    """)

    con.execute("""
        CREATE TEMP TABLE sc_silver AS
        SELECT DISTINCT ON (steam_appid, activity_month)
            steam_appid,
            game_name_sc,
            activity_month,
            avg_players,
            player_gain,
            is_initial_tracking_month,
            mom_gain_pct,
            peak_players
        FROM sc_passed_pre_dedup
        ORDER BY steam_appid, activity_month, peak_players DESC, avg_players DESC
    """)

    con.execute(f"COPY sc_quarantine TO '{sc_quar_p}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"COPY sc_silver TO '{sc_silver_p}' (FORMAT PARQUET, COMPRESSION ZSTD)")

    sc_n_bronze = con.execute("SELECT COUNT(*) FROM sc_bronze").fetchone()[0]
    sc_n_quar = con.execute("SELECT COUNT(*) FROM sc_quarantine").fetchone()[0]
    sc_n_pre = con.execute("SELECT COUNT(*) FROM sc_passed_pre_dedup").fetchone()[0]
    sc_n_silver = con.execute("SELECT COUNT(*) FROM sc_silver").fetchone()[0]
    sc_n_dups = sc_n_pre - sc_n_silver
    sc_n_dash_cleaned = con.execute("SELECT SUM(is_initial_tracking_month::INT) FROM sc_silver").fetchone()[0]

    assert sc_n_quar + sc_n_dups + sc_n_silver == sc_n_bronze, (
        f"SteamCharts reconciliation failed: {sc_n_quar} + {sc_n_dups} + {sc_n_silver} != {sc_n_bronze}"
    )

    sc_by_rule = con.execute("""
        SELECT rule, COUNT(*) AS rows
        FROM (SELECT unnest(failed_rules) AS rule FROM sc_quarantine)
        GROUP BY rule ORDER BY rows DESC
    """).fetchall()

    # ------------------------------------------------------------------
    # 2. GAMES CATALOG: Bronze -> Validated -> Quarantine + Deduplicated Silver
    # ------------------------------------------------------------------
    # Note: quote='"' and escape='"' enforce RFC 4180 CSV escaping (prevents
    # trailing backslashes in descriptions like AppID 551060 from breaking quotes).
    con.execute(f"""
        CREATE TEMP TABLE gm_bronze AS
        SELECT * FROM read_csv(
            '{gm_bronze_p}',
            auto_detect=true,
            all_varchar=true,
            quote='"',
            escape='"',
            strict_mode=false
        )
    """)

    con.execute("""
        CREATE TEMP TABLE gm_validated AS
        SELECT
            try_cast(trim(AppID) AS BIGINT) AS steam_appid,
            trim(Name) AS game_name,
            CAST(try_strptime(trim("Release date"), '%b %d, %Y') AS DATE) AS release_date,
            trim("Estimated owners") AS estimated_owners,
            coalesce(try_cast(trim("Peak CCU") AS BIGINT), 0) AS catalog_peak_ccu,
            coalesce(try_cast(trim("Required age") AS INTEGER), 0) AS required_age,
            try_cast(trim(Price) AS DOUBLE) AS price_usd,
            coalesce(try_cast(trim("Initial price") AS DOUBLE), try_cast(trim(Price) AS DOUBLE)) AS initial_price_usd,
            coalesce(try_cast(trim("Discount percent") AS DOUBLE), 0.0) AS discount_pct,
            coalesce(try_cast(trim("DLC count") AS INTEGER), 0) AS dlc_count,
            lower(trim(Windows)) = 'true' AS supports_windows,
            lower(trim(Mac)) = 'true' AS supports_mac,
            lower(trim(Linux)) = 'true' AS supports_linux,
            coalesce(try_cast(trim("Metacritic score") AS INTEGER), 0) AS metacritic_score,
            coalesce(try_cast(trim(Positive) AS BIGINT), 0) AS positive_reviews,
            coalesce(try_cast(trim(Negative) AS BIGINT), 0) AS negative_reviews,
            coalesce(try_cast(trim(Achievements) AS INTEGER), 0) AS achievements_count,
            coalesce(try_cast(trim(Recommendations) AS BIGINT), 0) AS recommendations,
            coalesce(try_cast(trim("Average playtime forever") AS BIGINT), 0) AS avg_playtime_forever_min,
            coalesce(try_cast(trim("Median playtime forever") AS BIGINT), 0) AS median_playtime_forever_min,
            coalesce(NULLIF(trim(Developers), ''), 'Unknown') AS developers,
            coalesce(NULLIF(trim(Publishers), ''), 'Unknown') AS publishers,
            coalesce(NULLIF(trim(Genres), ''), 'Unknown') AS genres_raw,
            coalesce(NULLIF(trim(split_part(Genres, ',', 1)), ''), 'Unknown') AS primary_genre,
            (NULLIF(trim(Genres), '') IS NULL) AS has_missing_genre,
            (NULLIF(trim(Developers), '') IS NULL) AS has_missing_developer,
            (NULLIF(trim(Publishers), '') IS NULL) AS has_missing_publisher,
            lower(trim("Uses AI")) = 'true' AS uses_ai,
            [r FOR r IN [
                CASE WHEN NOT coalesce(try_cast(trim(AppID) AS BIGINT) > 0, false) THEN 'valid_appid' END,
                CASE WHEN NULLIF(trim(Name), '') IS NULL THEN 'name_present' END,
                CASE WHEN NOT coalesce(try_cast(trim(Price) AS DOUBLE) >= 0, false) THEN 'valid_price' END,
                CASE WHEN NOT coalesce(try_cast(trim(Price) AS DOUBLE) <= 200, false) THEN 'plausible_price' END,
                CASE WHEN lower(coalesce(Name, '')) LIKE '%playtest%' THEN 'non_playtest_release' END,
                CASE WHEN try_strptime(trim("Release date"), '%b %d, %Y') IS NULL THEN 'valid_release_date' END,
                CASE WHEN NOT coalesce(
                    coalesce(try_cast(trim(Positive) AS BIGINT), 0) >= 0
                    AND coalesce(try_cast(trim(Negative) AS BIGINT), 0) >= 0,
                    false
                ) THEN 'non_negative_reviews' END
            ] IF r IS NOT NULL] AS failed_rules
        FROM gm_bronze
    """)

    con.execute(f"""
        CREATE TEMP TABLE gm_quarantine AS
        SELECT
            steam_appid,
            game_name,
            release_date,
            price_usd,
            primary_genre,
            failed_rules,
            array_to_string(failed_rules, '; ') AS quarantine_reason,
            '{batch_ts}' AS quarantined_at_utc
        FROM gm_validated
        WHERE len(failed_rules) > 0
    """)

    con.execute("""
        CREATE TEMP TABLE gm_passed_pre_dedup AS
        SELECT * EXCLUDE (failed_rules)
        FROM gm_validated
        WHERE len(failed_rules) = 0
    """)

    con.execute("""
        CREATE TEMP TABLE gm_silver AS
        SELECT DISTINCT ON (steam_appid)
            *
        FROM gm_passed_pre_dedup
        ORDER BY steam_appid, (positive_reviews + negative_reviews) DESC
    """)

    con.execute(f"COPY gm_quarantine TO '{gm_quar_p}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"COPY gm_silver TO '{gm_silver_p}' (FORMAT PARQUET, COMPRESSION ZSTD)")

    gm_n_bronze = con.execute("SELECT COUNT(*) FROM gm_bronze").fetchone()[0]
    gm_n_quar = con.execute("SELECT COUNT(*) FROM gm_quarantine").fetchone()[0]
    gm_n_pre = con.execute("SELECT COUNT(*) FROM gm_passed_pre_dedup").fetchone()[0]
    gm_n_silver = con.execute("SELECT COUNT(*) FROM gm_silver").fetchone()[0]
    gm_n_dups = gm_n_pre - gm_n_silver
    gm_n_missing_genre = con.execute("SELECT SUM(has_missing_genre::INT) FROM gm_silver").fetchone()[0]

    assert gm_n_quar + gm_n_dups + gm_n_silver == gm_n_bronze, (
        f"Games reconciliation failed: {gm_n_quar} + {gm_n_dups} + {gm_n_silver} != {gm_n_bronze}"
    )

    gm_by_rule = con.execute("""
        SELECT rule, COUNT(*) AS rows
        FROM (SELECT unnest(failed_rules) AS rule FROM gm_quarantine)
        GROUP BY rule ORDER BY rows DESC
    """).fetchall()

    # ------------------------------------------------------------------
    # 3. GENERATE AUTOMATED DATA QUALITY REPORT (CSV, Parquet & Markdown)
    # ------------------------------------------------------------------
    report_rows = [
        ("steamcharts", "rows_in_bronze", sc_n_bronze, "Audit Total", round(100.0, 2)),
        ("steamcharts", "rows_quarantined", sc_n_quar, "Quarantined", round(100.0 * sc_n_quar / sc_n_bronze, 2)),
        ("steamcharts", "duplicates_removed", sc_n_dups, "Uniqueness", round(100.0 * sc_n_dups / sc_n_bronze, 2)),
        ("steamcharts", "rows_passed_silver", sc_n_silver, "Clean Output", round(100.0 * sc_n_silver / sc_n_bronze, 2)),
        ("steamcharts", "cleaned_dash_gain_to_null", int(sc_n_dash_cleaned), "Flagged (Not Dropped)", round(100.0 * sc_n_dash_cleaned / sc_n_bronze, 2)),
    ]
    for rule, cnt in sc_by_rule:
        report_rows.append(
            ("steamcharts", f"failed_rule:{rule}", int(cnt), STEAMCHARTS_RULE_DIMS[rule], round(100.0 * cnt / sc_n_bronze, 2))
        )

    report_rows.extend([
        ("games_catalog", "rows_in_bronze", gm_n_bronze, "Audit Total", round(100.0, 2)),
        ("games_catalog", "rows_quarantined", gm_n_quar, "Quarantined", round(100.0 * gm_n_quar / gm_n_bronze, 2)),
        ("games_catalog", "duplicates_removed", gm_n_dups, "Uniqueness", round(100.0 * gm_n_dups / gm_n_bronze, 2)),
        ("games_catalog", "rows_passed_silver", gm_n_silver, "Clean Output", round(100.0 * gm_n_silver / gm_n_bronze, 2)),
        ("games_catalog", "flagged_missing_genre_imputed", int(gm_n_missing_genre), "Flagged (Not Dropped)", round(100.0 * gm_n_missing_genre / gm_n_bronze, 2)),
    ])
    for rule, cnt in gm_by_rule:
        report_rows.append(
            ("games_catalog", f"failed_rule:{rule}", int(cnt), GAMES_RULE_DIMS[rule], round(100.0 * cnt / gm_n_bronze, 2))
        )

    dq_df = pd.DataFrame(report_rows, columns=["dataset", "metric", "row_count", "dimension", "pct_of_bronze"])
    dq_df["run_utc"] = batch_ts

    dq_csv = GOLD_DIR / "data_quality_report.csv"
    dq_parquet = GOLD_DIR / "data_quality_report.parquet"
    dq_md = GOLD_DIR / "data_quality_report.md"

    dq_df.to_csv(dq_csv, index=False)
    dq_df.to_parquet(dq_parquet, index=False)

    md_lines = [
        "# Automated Data Quality & Reconciliation Report",
        "",
        f"Generated (UTC): `{batch_ts}`",
        "",
        "## Reconciliation Proof",
        f"- **SteamCharts:** `{sc_n_quar:,}` quarantined + `{sc_n_dups:,}` duplicates + `{sc_n_silver:,}` silver = **`{sc_n_bronze:,}`** bronze (0 unaccounted rows)",
        f"- **Games Catalog:** `{gm_n_quar:,}` quarantined + `{gm_n_dups:,}` duplicates + `{gm_n_silver:,}` silver = **`{gm_n_bronze:,}`** bronze (0 unaccounted rows)",
        "",
        "## Storage Compression Benchmark (Column Pruning + ZSTD Parquet)",
        f"- `steamcharts`: `{BRONZE_STEAMCHARTS.stat().st_size / 1e6:.2f} MB` (Bronze CSV) -> `{SILVER_STEAMCHARTS.stat().st_size / 1e6:.2f} MB` (Silver Parquet)",
        f"- `games`: `{BRONZE_GAMES.stat().st_size / 1e6:.2f} MB` (Bronze CSV) -> `{SILVER_GAMES.stat().st_size / 1e6:.2f} MB` (Silver Parquet)",
        "",
        "## Rule-by-Rule Breakdown",
        "",
        "| Dataset | Metric | Row Count | Dimension | % of Bronze |",
        "|---|---|---:|---|---:|",
    ]
    for _, r in dq_df.iterrows():
        md_lines.append(
            f"| {r['dataset']} | `{r['metric']}` | {int(r['row_count']):,} | {r['dimension']} | {r['pct_of_bronze']:.2f}% |"
        )
    dq_md.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    summary = {
        "run_utc": batch_ts,
        "steamcharts": {
            "bronze": sc_n_bronze,
            "quarantined": sc_n_quar,
            "duplicates": sc_n_dups,
            "silver": sc_n_silver,
            "reconciled": True,
            "bronze_mb": round(BRONZE_STEAMCHARTS.stat().st_size / 1e6, 2),
            "silver_parquet_mb": round(SILVER_STEAMCHARTS.stat().st_size / 1e6, 2),
        },
        "games": {
            "bronze": gm_n_bronze,
            "quarantined": gm_n_quar,
            "duplicates": gm_n_dups,
            "silver": gm_n_silver,
            "reconciled": True,
            "bronze_mb": round(BRONZE_GAMES.stat().st_size / 1e6, 2),
            "silver_parquet_mb": round(SILVER_GAMES.stat().st_size / 1e6, 2),
        },
    }
    return summary


if __name__ == "__main__":
    print(json.dumps(build_silver(), indent=2))
