"""Export lightweight, Looker Studio-ready Gold CSV marts directly from DuckDB Gold Star Schema.

Looker Studio works best on clean, pre-joined CSV/Google Sheets tables (< 5 MB each)
rather than raw Parquet star-schema joins. Every exported CSV reconciles strictly
against the Gold Star Schema (`fact_monthly_players`).
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

from src.pipeline.config import DASHBOARD_DIR, GOLD_DIR

LOOKER_DIR = DASHBOARD_DIR / "looker_studio"


def export_looker_studio() -> dict:
    """Export 5 reconciled Gold CSVs into dashboard/looker_studio/ for Looker Studio."""
    LOOKER_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    fact = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    d_date = (GOLD_DIR / "dim_date.parquet").as_posix()
    d_game = (GOLD_DIR / "dim_game.parquet").as_posix()
    d_genre = (GOLD_DIR / "dim_genre.parquet").as_posix()
    d_price = (GOLD_DIR / "dim_price_tier.parquet").as_posix()
    dq_p = (GOLD_DIR / "data_quality_report.parquet").as_posix()
    audit_p = (GOLD_DIR / "gold_reconciliation_audit.parquet").as_posix()

    # ------------------------------------------------------------------
    # 1. 01_monthly_kpi_summary.csv (Main Trends, Price Tier & Genre Page)
    # ------------------------------------------------------------------
    p1 = (LOOKER_DIR / "01_monthly_kpi_summary.csv").as_posix()
    con.execute(f"""
        COPY (
            SELECT
                strftime(d.activity_month, '%Y-%m-%d') AS activity_month,
                d.year,
                d.quarter_label,
                d.season,
                d.market_era,
                CASE WHEN d.is_steam_major_sale_month THEN 'Major Sale Month' ELSE 'Regular Month' END AS sale_month_flag,
                gn.genre_group,
                gn.primary_genre,
                pt.price_tier,
                pt.sort_order AS price_tier_sort,
                CASE
                    WHEN pt.price_tier = 'Free-to-Play ($0)' THEN 'Free-to-Play'
                    WHEN pt.price_tier = 'Unknown / Delisted' THEN 'Unknown / Delisted'
                    ELSE 'Paid'
                END AS monetisation_type,
                dg.catalog_status,
                COUNT(*) AS active_games,
                ROUND(SUM(f.avg_players), 2) AS total_avg_players,
                SUM(f.peak_players) AS sum_peak_players,
                MAX(f.peak_players) AS max_single_game_peak
            FROM read_parquet('{fact}') f
            JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
            JOIN read_parquet('{d_genre}') gn ON f.genre_key = gn.genre_key
            JOIN read_parquet('{d_price}') pt ON f.price_tier_key = pt.price_tier_key
            JOIN read_parquet('{d_game}') dg ON f.game_key = dg.game_key
            GROUP BY ALL
            ORDER BY activity_month, genre_group, price_tier_sort
        ) TO '{p1}' (HEADER, DELIMITER ',')
    """)

    # ------------------------------------------------------------------
    # 2. 02_retention_cohorts.csv (Months 0-24 Post-Launch Retention Curve)
    # ------------------------------------------------------------------
    # Stores both `sum_avg_players` at month M and `m0_baseline_avg_players`
    # for each (price_tier, genre_group) so Looker Studio can compute weighted
    # retention accurately across any filter slice via:
    #   SUM(sum_avg_players) / SUM(m0_baseline_avg_players)
    p2 = (LOOKER_DIR / "02_retention_cohorts.csv").as_posix()
    con.execute(f"""
        COPY (
            WITH cohort_cells AS (
                SELECT
                    pt.price_tier,
                    pt.sort_order AS price_tier_sort,
                    gn.genre_group,
                    f.months_since_release,
                    COUNT(DISTINCT f.game_key) AS cohort_games,
                    ROUND(SUM(f.avg_players), 2) AS sum_avg_players
                FROM read_parquet('{fact}') f
                JOIN read_parquet('{d_game}') dg ON f.game_key = dg.game_key
                JOIN read_parquet('{d_genre}') gn ON f.genre_key = gn.genre_key
                JOIN read_parquet('{d_price}') pt ON f.price_tier_key = pt.price_tier_key
                WHERE dg.release_year BETWEEN 2018 AND 2023
                  AND f.months_since_release BETWEEN 0 AND 24
                  AND pt.price_tier != 'Unknown / Delisted'
                GROUP BY 1, 2, 3, 4
            ),
            m0 AS (
                SELECT price_tier, genre_group, sum_avg_players AS m0_baseline_avg_players
                FROM cohort_cells
                WHERE months_since_release = 0 AND sum_avg_players > 0
            )
            SELECT
                c.months_since_release,
                c.price_tier,
                c.price_tier_sort,
                c.genre_group,
                c.cohort_games,
                c.sum_avg_players,
                m0.m0_baseline_avg_players,
                ROUND(100.0 * c.sum_avg_players / m0.m0_baseline_avg_players, 2) AS cell_retention_pct
            FROM cohort_cells c
            JOIN m0 ON c.price_tier = m0.price_tier AND c.genre_group = m0.genre_group
            ORDER BY c.price_tier_sort, c.genre_group, c.months_since_release
        ) TO '{p2}' (HEADER, DELIMITER ',')
    """)

    # ------------------------------------------------------------------
    # 3. 03_game_leaderboard.csv (Game-Level Drill-Down & Review Quality)
    # ------------------------------------------------------------------
    p3 = (LOOKER_DIR / "03_game_leaderboard.csv").as_posix()
    con.execute(f"""
        COPY (
            WITH game_agg AS (
                SELECT
                    f.game_key,
                    COUNT(*) AS tracked_months_active,
                    ROUND(AVG(f.avg_players), 2) AS lifetime_avg_concurrent,
                    MAX(f.peak_players) AS all_time_peak_players,
                    ROUND(AVG(CASE WHEN d.year = 2025 THEN f.avg_players END), 2) AS avg_concurrent_2025,
                    MAX(CASE WHEN d.year = 2025 THEN f.peak_players END) AS max_peak_2025,
                    ROUND(AVG(CASE WHEN d.year >= 2024 THEN f.avg_players END), 2) AS avg_concurrent_2024_2025
                FROM read_parquet('{fact}') f
                JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
                GROUP BY f.game_key
            )
            SELECT
                dg.steam_appid,
                dg.game_name,
                dg.catalog_status,
                coalesce(gn.genre_group, 'Unknown / Delisted') AS genre_group,
                dg.primary_genre,
                coalesce(pt.price_tier, 'Unknown / Delisted') AS price_tier,
                coalesce(pt.sort_order, 99) AS price_tier_sort,
                dg.release_year,
                dg.release_cohort,
                dg.price_usd,
                dg.platform_support,
                CASE WHEN dg.uses_ai THEN 'Uses AI' ELSE 'No AI Disclosed' END AS ai_disclosure_flag,
                dg.developers,
                dg.publishers,
                dg.metacritic_score,
                dg.positive_reviews,
                dg.negative_reviews,
                dg.total_reviews,
                ROUND(100.0 * dg.positive_reviews / NULLIF(dg.total_reviews, 0), 2) AS game_positive_review_pct,
                ga.tracked_months_active,
                ga.lifetime_avg_concurrent,
                ga.all_time_peak_players,
                coalesce(ga.avg_concurrent_2025, 0) AS avg_concurrent_2025,
                coalesce(ga.max_peak_2025, 0) AS max_peak_2025,
                coalesce(ga.avg_concurrent_2024_2025, 0) AS avg_concurrent_2024_2025
            FROM read_parquet('{d_game}') dg
            JOIN game_agg ga ON dg.game_key = ga.game_key
            LEFT JOIN read_parquet('{d_genre}') gn ON dg.primary_genre = gn.primary_genre
            LEFT JOIN read_parquet('{d_price}') pt ON (
                CASE
                    WHEN dg.catalog_status != 'Matched in Store Catalog' OR dg.price_usd IS NULL THEN -1
                    WHEN dg.price_usd = 0 THEN 1
                    WHEN dg.price_usd < 10 THEN 2
                    WHEN dg.price_usd < 30 THEN 3
                    WHEN dg.price_usd < 60 THEN 4
                    ELSE 5
                END
            ) = pt.price_tier_key
            WHERE dg.game_key > 0
            ORDER BY avg_concurrent_2025 DESC, all_time_peak_players DESC
        ) TO '{p3}' (HEADER, DELIMITER ',')
    """)

    # ------------------------------------------------------------------
    # 4 & 5. Trust / Governance Audit CSVs for Page 3
    # ------------------------------------------------------------------
    p4 = (LOOKER_DIR / "04_data_quality_report.csv").as_posix()
    con.execute(f"COPY (SELECT * FROM read_parquet('{dq_p}')) TO '{p4}' (HEADER, DELIMITER ',')")

    p5 = (LOOKER_DIR / "05_reconciliation_audit.csv").as_posix()
    con.execute(f"COPY (SELECT * FROM read_parquet('{audit_p}')) TO '{p5}' (HEADER, DELIMITER ',')")

    # Verify strict reconciliation between 01_monthly_kpi_summary.csv and Gold fact_monthly_players
    fact_avg, fact_peak = con.execute(
        f"SELECT ROUND(SUM(avg_players), 2), SUM(peak_players) FROM read_parquet('{fact}')"
    ).fetchone()
    ls_avg, ls_peak = con.execute(
        f"SELECT ROUND(SUM(total_avg_players), 2), SUM(sum_peak_players) FROM read_csv_auto('{p1}')"
    ).fetchone()
    assert abs(fact_avg - ls_avg) < 1.0, f"Looker Studio avg_players mismatch: {fact_avg} vs {ls_avg}"
    assert fact_peak == ls_peak, f"Looker Studio peak_players mismatch: {fact_peak} vs {ls_peak}"

    files = {}
    for fn in (
        "01_monthly_kpi_summary.csv",
        "02_retention_cohorts.csv",
        "03_game_leaderboard.csv",
        "04_data_quality_report.csv",
        "05_reconciliation_audit.csv",
    ):
        fp = LOOKER_DIR / fn
        cnt = con.execute(f"SELECT COUNT(*) FROM read_csv_auto('{fp.as_posix()}')").fetchone()[0]
        files[fn] = {"rows": int(cnt), "size_kb": round(fp.stat().st_size / 1024, 1)}

    return {
        "output_dir": str(LOOKER_DIR.relative_to(DASHBOARD_DIR.parent)),
        "reconciled_with_gold_fact": True,
        "files": files,
    }


if __name__ == "__main__":
    print(json.dumps(export_looker_studio(), indent=2))
