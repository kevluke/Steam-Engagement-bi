"""Step 3: Automated Source Profiling & Join Key-Coverage Assessment (Day 4 C6.1 & C6.3)."""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb

from src.pipeline.config import BRONZE_GAMES, BRONZE_STEAMCHARTS, DOCS_DIR


def _read_csv_sql(path: Path) -> str:
    p = str(path).replace("\\", "/")
    return f"read_csv('{p}', auto_detect=true, ignore_errors=false, all_varchar=true)"


def profile_sources() -> dict:
    """Profile both Bronze CSVs using DuckDB and measure steam_appid -> AppID join coverage."""
    con = duckdb.connect()

    sc_path = str(BRONZE_STEAMCHARTS).replace("\\", "/")
    gm_path = str(BRONZE_GAMES).replace("\\", "/")

    con.execute(f"CREATE VIEW raw_sc AS SELECT * FROM read_csv('{sc_path}', auto_detect=true, all_varchar=true)")
    con.execute(f"CREATE VIEW raw_gm AS SELECT * FROM read_csv('{gm_path}', auto_detect=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false)")

    sc_rows = con.execute("SELECT COUNT(*) FROM raw_sc").fetchone()[0]
    gm_rows = con.execute("SELECT COUNT(*) FROM raw_gm").fetchone()[0]

    sc_cols = [r[0] for r in con.execute("DESCRIBE raw_sc").fetchall()]
    gm_cols = [r[0] for r in con.execute("DESCRIBE raw_gm").fetchall()]

    # Inspect steamcharts anomalies
    sc_anomalies = con.execute("""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT steam_appid) AS distinct_appids,
            SUM(CASE WHEN trim(month) = 'Last 30 Days' THEN 1 ELSE 0 END) AS last_30_days_rows,
            SUM(CASE WHEN try_strptime(trim(month), '%b-%y') IS NULL AND trim(month) != 'Last 30 Days' THEN 1 ELSE 0 END) AS other_bad_month_rows,
            SUM(CASE WHEN try_cast(steam_appid AS BIGINT) IS NULL OR try_cast(steam_appid AS BIGINT) <= 0 THEN 1 ELSE 0 END) AS bad_appid,
            SUM(CASE WHEN try_cast(avg_players AS DOUBLE) IS NULL OR try_cast(avg_players AS DOUBLE) < 0 THEN 1 ELSE 0 END) AS bad_avg_players,
            SUM(CASE WHEN try_cast(avg_players AS DOUBLE) = 0 THEN 1 ELSE 0 END) AS zero_avg_players,
            SUM(CASE WHEN try_cast(peak_players AS BIGINT) IS NULL OR try_cast(peak_players AS BIGINT) < 0 THEN 1 ELSE 0 END) AS bad_peak_players,
            SUM(CASE WHEN try_cast(peak_players AS BIGINT) = 0 THEN 1 ELSE 0 END) AS zero_peak_players,
            SUM(CASE WHEN try_cast(avg_players AS DOUBLE) > try_cast(peak_players AS DOUBLE) THEN 1 ELSE 0 END) AS avg_gt_peak,
            SUM(CASE WHEN trim(gain) = '-' OR try_cast(gain AS DOUBLE) IS NULL THEN 1 ELSE 0 END) AS non_numeric_gain,
            SUM(CASE WHEN trim(name) IS NULL OR trim(name) = '' THEN 1 ELSE 0 END) AS missing_name,
            MIN(try_strptime(trim(month), '%b-%y')) AS min_month,
            MAX(try_strptime(trim(month), '%b-%y')) AS max_month
        FROM raw_sc
    """).fetchdf().to_dict(orient="records")[0]

    sc_dup_pairs = con.execute("""
        SELECT COUNT(*) - COUNT(DISTINCT (steam_appid, trim(month))) FROM raw_sc
    """).fetchone()[0]

    # Sample any weird months
    weird_months = con.execute("""
        SELECT trim(month) AS m, COUNT(*) AS cnt
        FROM raw_sc
        WHERE try_strptime(trim(month), '%b-%y') IS NULL
        GROUP BY 1 ORDER BY 2 DESC LIMIT 10
    """).fetchall()

    # Inspect games anomalies
    gm_anomalies = con.execute("""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT AppID) AS distinct_appids,
            COUNT(*) - COUNT(DISTINCT AppID) AS duplicate_appids,
            SUM(CASE WHEN try_cast(AppID AS BIGINT) IS NULL OR try_cast(AppID AS BIGINT) <= 0 THEN 1 ELSE 0 END) AS bad_appid,
            SUM(CASE WHEN Name IS NULL OR trim(Name) = '' THEN 1 ELSE 0 END) AS missing_name,
            SUM(CASE WHEN try_cast(Price AS DOUBLE) IS NULL OR try_cast(Price AS DOUBLE) < 0 THEN 1 ELSE 0 END) AS bad_price,
            SUM(CASE WHEN Genres IS NULL OR trim(Genres) = '' THEN 1 ELSE 0 END) AS missing_genres,
            SUM(CASE WHEN Developers IS NULL OR trim(Developers) = '' THEN 1 ELSE 0 END) AS missing_developers,
            SUM(CASE WHEN Publishers IS NULL OR trim(Publishers) = '' THEN 1 ELSE 0 END) AS missing_publishers,
            SUM(CASE WHEN "Release date" IS NULL OR trim("Release date") = '' THEN 1 ELSE 0 END) AS missing_release_date,
            SUM(CASE WHEN try_cast(Positive AS BIGINT) < 0 OR try_cast(Negative AS BIGINT) < 0 THEN 1 ELSE 0 END) AS negative_reviews,
            SUM(CASE WHEN lower(trim("Uses AI")) = 'true' THEN 1 ELSE 0 END) AS uses_ai_true
        FROM raw_gm
    """).fetchdf().to_dict(orient="records")[0]

    # Sample release date formats in games
    sample_dates = con.execute("""
        SELECT "Release date", COUNT(*) AS cnt
        FROM raw_gm
        WHERE try_strptime(trim("Release date"), '%b %d, %Y') IS NULL
          AND "Release date" IS NOT NULL AND trim("Release date") != ''
        GROUP BY 1 ORDER BY 2 DESC LIMIT 10
    """).fetchall()

    # Join key coverage: steamcharts.steam_appid -> games.AppID (Day 4 C6.3)
    coverage = con.execute("""
        WITH gm_keys AS (
            SELECT DISTINCT try_cast(AppID AS BIGINT) AS appid
            FROM raw_gm
            WHERE try_cast(AppID AS BIGINT) IS NOT NULL
        ),
        sc_joined AS (
            SELECT
                try_cast(s.steam_appid AS BIGINT) AS appid,
                s.name,
                g.appid AS matched_appid
            FROM raw_sc s
            LEFT JOIN gm_keys g ON try_cast(s.steam_appid AS BIGINT) = g.appid
        )
        SELECT
            COUNT(*) AS total_sc_rows,
            SUM(CASE WHEN matched_appid IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows,
            ROUND(100.0 * SUM(CASE WHEN matched_appid IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 2) AS row_coverage_pct,
            COUNT(DISTINCT appid) AS total_sc_keys,
            COUNT(DISTINCT CASE WHEN matched_appid IS NOT NULL THEN appid END) AS matched_keys,
            ROUND(100.0 * COUNT(DISTINCT CASE WHEN matched_appid IS NOT NULL THEN appid END) / COUNT(DISTINCT appid), 2) AS key_coverage_pct
        FROM sc_joined
    """).fetchdf().to_dict(orient="records")[0]

    top_unmatched = con.execute("""
        WITH gm_keys AS (
            SELECT DISTINCT try_cast(AppID AS BIGINT) AS appid
            FROM raw_gm
            WHERE try_cast(AppID AS BIGINT) IS NOT NULL
        )
        SELECT s.steam_appid, ANY_VALUE(s.name) AS name, COUNT(*) AS rows
        FROM raw_sc s
        LEFT JOIN gm_keys g ON try_cast(s.steam_appid AS BIGINT) = g.appid
        WHERE g.appid IS NULL
        GROUP BY s.steam_appid
        ORDER BY rows DESC
        LIMIT 10
    """).fetchall()

    result = {
        "files": {
            "steamcharts.csv": {"size_mb": round(os.path.getsize(BRONZE_STEAMCHARTS) / 1e6, 2), "rows": sc_rows, "columns": len(sc_cols)},
            "games.csv": {"size_mb": round(os.path.getsize(BRONZE_GAMES) / 1e6, 2), "rows": gm_rows, "columns": len(gm_cols)},
        },
        "steamcharts_profile": {k: (str(v) if not isinstance(v, (int, float, type(None))) else v) for k, v in sc_anomalies.items()},
        "steamcharts_duplicate_appid_month": int(sc_dup_pairs),
        "steamcharts_unparsed_months_top10": weird_months,
        "games_profile": {k: (str(v) if not isinstance(v, (int, float, type(None))) else v) for k, v in gm_anomalies.items()},
        "games_nonstandard_release_dates_top10": sample_dates,
        "join_coverage": coverage,
        "top_unmatched_appids": top_unmatched,
    }

    out_path = DOCS_DIR / "source_profile.json"
    out_path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    return result


if __name__ == "__main__":
    profile = profile_sources()
    print(json.dumps(profile, indent=2, default=str))
