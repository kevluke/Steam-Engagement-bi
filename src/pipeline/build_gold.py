"""Step 5: DuckDB Gold Star Schema & Parquet Exports.

Builds Kimball dimensional tables (dim_date, dim_genre, dim_price_tier, dim_game)
and fact_monthly_players inside data/steam_warehouse.duckdb, verifies exact
Silver-to-Gold reconciliation, and exports all Gold tables to data/gold/*.parquet
for direct import into Power BI Desktop.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import duckdb

from src.pipeline.config import (
    DUCKDB_PATH,
    GOLD_DIR,
    SILVER_GAMES,
    SILVER_STEAMCHARTS,
    ensure_directories,
)


def _sql_path(p) -> str:
    return str(p).replace("\\", "/")


def build_gold() -> dict:
    """Build Star Schema in DuckDB, verify reconciliation, and export Gold Parquets."""
    ensure_directories()
    run_utc = datetime.now(timezone.utc).isoformat()

    con = duckdb.connect(str(DUCKDB_PATH))
    sc_p = _sql_path(SILVER_STEAMCHARTS)
    gm_p = _sql_path(SILVER_GAMES)

    # Register Silver views inside warehouse
    con.execute(f"CREATE OR REPLACE VIEW v_silver_steamcharts AS SELECT * FROM read_parquet('{sc_p}')")
    con.execute(f"CREATE OR REPLACE VIEW v_silver_games AS SELECT * FROM read_parquet('{gm_p}')")

    # ------------------------------------------------------------------
    # 1. dim_date (Monthly calendar grain matching fact_monthly_players)
    # ------------------------------------------------------------------
    con.execute("""
        CREATE OR REPLACE TABLE dim_date AS
        SELECT
            -1 AS date_key,
            NULL::DATE AS activity_month,
            NULL::INTEGER AS year,
            NULL::INTEGER AS quarter,
            'Unknown' AS quarter_label,
            NULL::INTEGER AS month_num,
            'Unknown' AS month_name,
            'Unknown' AS year_month,
            'Unknown' AS season,
            FALSE AS is_steam_major_sale_month,
            'Unknown' AS market_era
        UNION ALL
        SELECT
            CAST(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
            d AS activity_month,
            EXTRACT(YEAR FROM d)::INTEGER AS year,
            EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
            strftime(d, '%Y') || '-Q' || CAST(EXTRACT(QUARTER FROM d)::INTEGER AS VARCHAR) AS quarter_label,
            EXTRACT(MONTH FROM d)::INTEGER AS month_num,
            strftime(d, '%b') AS month_name,
            strftime(d, '%Y-%m') AS year_month,
            CASE
                WHEN EXTRACT(MONTH FROM d) IN (12, 1, 2) THEN 'Winter'
                WHEN EXTRACT(MONTH FROM d) IN (3, 4, 5) THEN 'Spring'
                WHEN EXTRACT(MONTH FROM d) IN (6, 7, 8) THEN 'Summer'
                ELSE 'Autumn'
            END AS season,
            (EXTRACT(MONTH FROM d) IN (6, 7, 11, 12)) AS is_steam_major_sale_month,
            CASE
                WHEN EXTRACT(YEAR FROM d) < 2020 THEN 'Pre-COVID (2012-2019)'
                WHEN EXTRACT(YEAR FROM d) IN (2020, 2021) THEN 'COVID Boom (2020-2021)'
                ELSE 'Post-COVID (2022-2025)'
            END AS market_era
        FROM (
            SELECT DISTINCT activity_month AS d
            FROM v_silver_steamcharts
            WHERE activity_month IS NOT NULL
        )
        ORDER BY date_key
    """)

    # ------------------------------------------------------------------
    # 2. dim_genre (Conformed primary genre + business genre group)
    # ------------------------------------------------------------------
    con.execute("""
        CREATE OR REPLACE TABLE dim_genre AS
        WITH distinct_genres AS (
            SELECT DISTINCT primary_genre
            FROM v_silver_games
            WHERE primary_genre IS NOT NULL AND primary_genre != 'Unknown'
        )
        SELECT
            -1 AS genre_key,
            'Unknown / Delisted' AS primary_genre,
            'Unknown / Delisted' AS genre_group
        UNION ALL
        SELECT
            ROW_NUMBER() OVER (ORDER BY primary_genre)::INTEGER AS genre_key,
            primary_genre,
            CASE
                WHEN primary_genre IN ('Action', 'Violent', 'Gore') THEN 'Action & Shooters'
                WHEN primary_genre IN ('RPG', 'Massively Multiplayer', 'Strategy') THEN 'RPG, MMO & Strategy'
                WHEN primary_genre IN ('Adventure', 'Casual') THEN 'Adventure & Casual'
                WHEN primary_genre IN ('Simulation', 'Racing', 'Sports') THEN 'Simulation, Racing & Sports'
                WHEN primary_genre IN ('Indie', 'Free To Play', 'Early Access') THEN 'Indie & Free-to-Play'
                ELSE 'Software & Other'
            END AS genre_group
        FROM distinct_genres
        ORDER BY genre_key
    """)

    # ------------------------------------------------------------------
    # 3. dim_price_tier (Commercial pricing bands with explicit sort order)
    # ------------------------------------------------------------------
    con.execute("""
        CREATE OR REPLACE TABLE dim_price_tier AS
        SELECT * FROM (VALUES
            (-1, 'Unknown / Delisted', 99),
            (1,  'Free-to-Play ($0)', 1),
            (2,  'Budget ($0.01-$9.99)', 2),
            (3,  'Mid-Tier ($10-$29.99)', 3),
            (4,  'Premium ($30-$59.99)', 4),
            (5,  'AAA ($60+)', 5)
        ) AS t(price_tier_key, price_tier, sort_order)
    """)

    # ------------------------------------------------------------------
    # 4. dim_game (Every tracked game in Silver SteamCharts + catalog attrs)
    # ------------------------------------------------------------------
    # Uses LEFT JOIN from tracked SteamCharts appids to Silver Games so the
    # ~354 delisted/legacy titles remain searchable by name with catalog_status
    # explicitly labeled 'Delisted / Unmatched' instead of being dropped.
    con.execute("""
        CREATE OR REPLACE TABLE dim_game AS
        WITH sc_games AS (
            SELECT
                steam_appid,
                ARG_MAX(game_name_sc, activity_month) AS sc_latest_name,
                MIN(activity_month) AS first_tracked_month,
                MAX(activity_month) AS last_tracked_month,
                COUNT(*) AS tracked_months
            FROM v_silver_steamcharts
            GROUP BY steam_appid
        ),
        combined AS (
            SELECT
                sc.steam_appid,
                coalesce(g.game_name, sc.sc_latest_name) AS game_name,
                CASE WHEN g.steam_appid IS NOT NULL THEN 'Matched in Store Catalog'
                     ELSE 'Delisted / Unmatched' END AS catalog_status,
                g.release_date,
                EXTRACT(YEAR FROM g.release_date)::INTEGER AS release_year,
                CASE
                    WHEN g.release_date IS NULL THEN 'Unknown'
                    WHEN EXTRACT(YEAR FROM g.release_date) < 2012 THEN 'Classic (<2012)'
                    WHEN EXTRACT(YEAR FROM g.release_date) <= 2015 THEN '2012-2015'
                    WHEN EXTRACT(YEAR FROM g.release_date) <= 2019 THEN '2016-2019'
                    WHEN EXTRACT(YEAR FROM g.release_date) <= 2022 THEN '2020-2022'
                    ELSE '2023-2025'
                END AS release_cohort,
                g.price_usd,
                g.initial_price_usd,
                g.discount_pct,
                coalesce(g.dlc_count, 0) AS dlc_count,
                coalesce(g.developers, 'Unknown') AS developers,
                coalesce(g.publishers, 'Unknown') AS publishers,
                coalesce(g.primary_genre, 'Unknown / Delisted') AS primary_genre,
                coalesce(g.genres_raw, 'Unknown') AS genres_raw,
                coalesce(g.supports_windows, FALSE) AS supports_windows,
                coalesce(g.supports_mac, FALSE) AS supports_mac,
                coalesce(g.supports_linux, FALSE) AS supports_linux,
                CASE
                    WHEN g.steam_appid IS NULL THEN 'Unknown'
                    WHEN g.supports_mac OR g.supports_linux THEN 'Cross-Platform (Mac/Linux)'
                    WHEN g.supports_windows THEN 'Windows Only'
                    ELSE 'Other'
                END AS platform_support,
                coalesce(g.metacritic_score, 0) AS metacritic_score,
                coalesce(g.positive_reviews, 0) AS positive_reviews,
                coalesce(g.negative_reviews, 0) AS negative_reviews,
                coalesce(g.positive_reviews, 0) + coalesce(g.negative_reviews, 0) AS total_reviews,
                coalesce(g.uses_ai, FALSE) AS uses_ai,
                sc.first_tracked_month,
                sc.last_tracked_month,
                sc.tracked_months
            FROM sc_games sc
            LEFT JOIN v_silver_games g ON sc.steam_appid = g.steam_appid
        )
        SELECT
            -1 AS game_key,
            -1::BIGINT AS steam_appid,
            'Unknown' AS game_name,
            'Unknown' AS catalog_status,
            NULL::DATE AS release_date,
            NULL::INTEGER AS release_year,
            'Unknown' AS release_cohort,
            NULL::DOUBLE AS price_usd,
            NULL::DOUBLE AS initial_price_usd,
            NULL::DOUBLE AS discount_pct,
            0 AS dlc_count,
            'Unknown' AS developers,
            'Unknown' AS publishers,
            'Unknown / Delisted' AS primary_genre,
            'Unknown' AS genres_raw,
            FALSE AS supports_windows,
            FALSE AS supports_mac,
            FALSE AS supports_linux,
            'Unknown' AS platform_support,
            0 AS metacritic_score,
            0::BIGINT AS positive_reviews,
            0::BIGINT AS negative_reviews,
            0::BIGINT AS total_reviews,
            FALSE AS uses_ai,
            NULL::DATE AS first_tracked_month,
            NULL::DATE AS last_tracked_month,
            0::BIGINT AS tracked_months
        UNION ALL
        SELECT
            ROW_NUMBER() OVER (ORDER BY steam_appid)::INTEGER AS game_key,
            *
        FROM combined
        ORDER BY game_key
    """)

    # ------------------------------------------------------------------
    # 5. fact_monthly_players (Grain: 1 row per game per calendar month)
    # ------------------------------------------------------------------
    con.execute("""
        CREATE OR REPLACE TABLE fact_monthly_players AS
        SELECT
            coalesce(d.date_key, -1) AS date_key,
            coalesce(dg.game_key, -1) AS game_key,
            coalesce(gn.genre_key, -1) AS genre_key,
            CASE
                WHEN g.steam_appid IS NULL OR g.price_usd IS NULL THEN -1
                WHEN g.price_usd = 0 THEN 1
                WHEN g.price_usd < 10 THEN 2
                WHEN g.price_usd < 30 THEN 3
                WHEN g.price_usd < 60 THEN 4
                ELSE 5
            END AS price_tier_key,
            s.steam_appid,
            s.avg_players,
            s.peak_players,
            s.player_gain,
            s.mom_gain_pct,
            s.is_initial_tracking_month,
            CASE
                WHEN g.release_date IS NULL THEN NULL
                ELSE (
                    (EXTRACT(YEAR FROM s.activity_month)::INTEGER - EXTRACT(YEAR FROM g.release_date)::INTEGER) * 12
                    + (EXTRACT(MONTH FROM s.activity_month)::INTEGER - EXTRACT(MONTH FROM g.release_date)::INTEGER)
                )
            END AS months_since_release
        FROM v_silver_steamcharts s
        LEFT JOIN dim_date d
            ON d.activity_month = s.activity_month
        LEFT JOIN dim_game dg
            ON dg.steam_appid = s.steam_appid
        LEFT JOIN v_silver_games g
            ON g.steam_appid = s.steam_appid
        LEFT JOIN dim_genre gn
            ON gn.primary_genre = g.primary_genre
    """)

    # ------------------------------------------------------------------
    # 6. Pre-aggregated Gold Monthly KPI Mart (lightweight overview table)
    # ------------------------------------------------------------------
    con.execute("""
        CREATE OR REPLACE TABLE gold_monthly_kpi_summary AS
        SELECT
            d.date_key,
            d.activity_month,
            d.year,
            d.quarter_label,
            d.market_era,
            gn.genre_group,
            gn.primary_genre,
            pt.price_tier,
            pt.sort_order AS price_tier_sort,
            dg.catalog_status,
            COUNT(*) AS active_games,
            ROUND(SUM(f.avg_players), 2) AS total_avg_players,
            SUM(f.peak_players) AS sum_peak_players,
            MAX(f.peak_players) AS max_single_game_peak
        FROM fact_monthly_players f
        JOIN dim_date d ON f.date_key = d.date_key
        JOIN dim_genre gn ON f.genre_key = gn.genre_key
        JOIN dim_price_tier pt ON f.price_tier_key = pt.price_tier_key
        JOIN dim_game dg ON f.game_key = dg.game_key
        GROUP BY ALL
        ORDER BY d.activity_month, gn.genre_group, pt.sort_order
    """)

    # ------------------------------------------------------------------
    # 7. Exact Silver-to-Gold Reconciliation Audit
    # ------------------------------------------------------------------
    s_cnt, s_avg_sum, s_peak_sum = con.execute("""
        SELECT COUNT(*), ROUND(SUM(avg_players), 2), SUM(peak_players)
        FROM v_silver_steamcharts
    """).fetchone()

    g_cnt, g_avg_sum, g_peak_sum = con.execute("""
        SELECT COUNT(*), ROUND(SUM(avg_players), 2), SUM(peak_players)
        FROM fact_monthly_players
    """).fetchone()

    m_avg_sum, m_peak_sum = con.execute("""
        SELECT ROUND(SUM(total_avg_players), 2), SUM(sum_peak_players)
        FROM gold_monthly_kpi_summary
    """).fetchone()

    assert s_cnt == g_cnt, f"Row count mismatch Silver ({s_cnt}) vs Gold ({g_cnt})"
    assert abs(s_avg_sum - g_avg_sum) < 0.01, f"avg_players sum mismatch: {s_avg_sum} vs {g_avg_sum}"
    assert s_peak_sum == g_peak_sum, f"peak_players sum mismatch: {s_peak_sum} vs {g_peak_sum}"
    assert abs(g_avg_sum - m_avg_sum) < 1.0, f"Gold fact vs summary mart avg_players mismatch: {g_avg_sum} vs {m_avg_sum}"
    assert g_peak_sum == m_peak_sum, f"Gold fact vs summary mart peak_players mismatch: {g_peak_sum} vs {m_peak_sum}"

    con.execute(f"""
        CREATE OR REPLACE TABLE gold_reconciliation_audit AS
        SELECT * FROM (VALUES
            ('silver_to_gold_rows',          {s_cnt}::DOUBLE,      {g_cnt}::DOUBLE,      {(s_cnt == g_cnt)}, '{run_utc}'),
            ('silver_to_gold_sum_avg',       {s_avg_sum}::DOUBLE,  {g_avg_sum}::DOUBLE,  {(abs(s_avg_sum - g_avg_sum) < 0.01)}, '{run_utc}'),
            ('silver_to_gold_sum_peak',      {s_peak_sum}::DOUBLE, {g_peak_sum}::DOUBLE, {(s_peak_sum == g_peak_sum)}, '{run_utc}'),
            ('gold_fact_to_mart_sum_peak',   {g_peak_sum}::DOUBLE, {m_peak_sum}::DOUBLE, {(g_peak_sum == m_peak_sum)}, '{run_utc}')
        ) AS t(check_name, source_value, target_value, passed, audited_at_utc)
    """)

    # ------------------------------------------------------------------
    # 8. Export all Gold tables to Parquet for Power BI
    # ------------------------------------------------------------------
    gold_tables = [
        "dim_date",
        "dim_genre",
        "dim_price_tier",
        "dim_game",
        "fact_monthly_players",
        "gold_monthly_kpi_summary",
        "gold_reconciliation_audit",
    ]
    exports = {}
    for tbl in gold_tables:
        out_file = GOLD_DIR / f"{tbl}.parquet"
        con.execute(f"COPY {tbl} TO '{_sql_path(out_file)}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        row_cnt = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
        exports[tbl] = {
            "rows": int(row_cnt),
            "size_kb": round(out_file.stat().st_size / 1024, 1),
        }

    # Check unknown-member distribution in fact_monthly_players
    unknown_stats = con.execute("""
        SELECT
            SUM((date_key = -1)::INT) AS unknown_date,
            SUM((game_key = -1)::INT) AS unknown_game,
            SUM((genre_key = -1)::INT) AS unknown_genre,
            SUM((price_tier_key = -1)::INT) AS unknown_price_tier
        FROM fact_monthly_players
    """).fetchdf().to_dict(orient="records")[0]

    con.close()

    return {
        "run_utc": run_utc,
        "duckdb_path": str(DUCKDB_PATH.name),
        "reconciliation": {
            "silver_rows": int(s_cnt),
            "gold_rows": int(g_cnt),
            "sum_avg_players": float(g_avg_sum),
            "sum_peak_players": int(g_peak_sum),
            "all_checks_passed": True,
        },
        "unknown_member_counts": {k: int(v) for k, v in unknown_stats.items()},
        "exports": exports,
    }


if __name__ == "__main__":
    print(json.dumps(build_gold(), indent=2))
