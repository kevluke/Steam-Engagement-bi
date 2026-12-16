"""Step 6: Generate Visual Audit & Executive Preview Charts directly from Gold Parquet.

Reads ONLY from data/gold/*.parquet (never raw Bronze data) to produce clean,
Storytelling-with-Data compliant charts (message titles, zero-based bars,
direct labels, minimal clutter) and prints exact Gold KPI benchmarks so you
can reconcile your Power BI Desktop visuals against verified pipeline numbers.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
matplotlib.use("Agg")
import duckdb
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import pandas as pd

from src.pipeline.config import DASHBOARD_DIR, GOLD_DIR

PREVIEWS_DIR = DASHBOARD_DIR / "previews"


def generate_audit_charts() -> dict:
    PREVIEWS_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    fact = (GOLD_DIR / "fact_monthly_players.parquet").as_posix()
    d_date = (GOLD_DIR / "dim_date.parquet").as_posix()
    d_game = (GOLD_DIR / "dim_game.parquet").as_posix()
    d_genre = (GOLD_DIR / "dim_genre.parquet").as_posix()
    d_price = (GOLD_DIR / "dim_price_tier.parquet").as_posix()
    dq_p = (GOLD_DIR / "data_quality_report.parquet").as_posix()

    # Palette (restrained, high-contrast storytelling style)
    TEAL = "#0f6e6e"
    AMBER = "#c86d1f"
    SLATE = "#4a5568"
    LIGHT = "#cbd5e0"
    RED = "#b83232"

    plt.rcParams.update({
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.edgecolor": "#cbd5e0",
        "font.size": 10,
        "text.parse_math": False,
    })

    # ------------------------------------------------------------------
    # Chart 1: Monthly Total Concurrent Players Trend (2012-2025)
    # ------------------------------------------------------------------
    df_trend = con.execute(f"""
        SELECT
            d.activity_month,
            SUM(f.avg_players) / 1e6 AS avg_players_m,
            SUM(CASE WHEN pt.price_tier = 'Free-to-Play ($0)' THEN f.avg_players ELSE 0 END) / 1e6 AS f2p_m,
            SUM(CASE WHEN pt.price_tier NOT IN ('Free-to-Play ($0)', 'Unknown / Delisted') THEN f.avg_players ELSE 0 END) / 1e6 AS paid_m
        FROM read_parquet('{fact}') f
        JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
        JOIN read_parquet('{d_price}') pt ON f.price_tier_key = pt.price_tier_key
        GROUP BY d.activity_month
        ORDER BY d.activity_month
    """).fetchdf()
    df_trend["activity_month"] = pd.to_datetime(df_trend["activity_month"])

    fig, ax = plt.subplots(figsize=(10.5, 4.6))
    ax.plot(df_trend["activity_month"], df_trend["avg_players_m"], color=TEAL, lw=2.2, label="Total Tracked Concurrent Players")
    ax.plot(df_trend["activity_month"], df_trend["f2p_m"], color=AMBER, lw=1.6, ls="--", label="Free-to-Play ($0)")
    ax.plot(df_trend["activity_month"], df_trend["paid_m"], color=SLATE, lw=1.6, ls=":", label="Paid Titles")
    ax.axvspan(pd.Timestamp("2020-03-01"), pd.Timestamp("2021-12-01"), color="#edf2f7", alpha=0.8, label="COVID Boom (2020-2021)")
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Avg Concurrent Players (Millions)")
    ax.set_title("Steam Concurrent Players Grew Steadily Through 2025, Anchored by Free-to-Play Titles", loc="left", fontweight="bold", pad=12)
    ax.legend(frameon=False, loc="upper left", ncol=2, fontsize=9)
    ax.grid(axis="y", color="#edf2f7", lw=0.8)
    fig.text(0.01, 0.01, "Source: Gold Star Schema (fact_monthly_players + dim_date + dim_price_tier) | 611,030 reconciled rows (Jul 2012 - Sep 2025)", fontsize=8, color=SLATE)
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    fig.savefig(PREVIEWS_DIR / "01_monthly_player_trend.png", dpi=150)
    plt.close(fig)

    # ------------------------------------------------------------------
    # Chart 2: Avg Concurrent Players by Price Tier (2024-2025 Recent Window)
    # ------------------------------------------------------------------
    df_price = con.execute(f"""
        WITH monthly AS (
            SELECT d.date_key, pt.price_tier, pt.sort_order, SUM(f.avg_players) AS m_avg
            FROM read_parquet('{fact}') f
            JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
            JOIN read_parquet('{d_price}') pt ON f.price_tier_key = pt.price_tier_key
            WHERE d.year >= 2024
            GROUP BY 1, 2, 3
        )
        SELECT price_tier, sort_order, ROUND(AVG(m_avg) / 1e6, 3) AS avg_concurrent_m
        FROM monthly
        GROUP BY 1, 2
        ORDER BY sort_order
    """).fetchdf()

    fig, ax = plt.subplots(figsize=(9.5, 4.4))
    colors = [AMBER if "Free-to-Play" in p else (LIGHT if "Unknown" in p else TEAL) for p in df_price["price_tier"]]
    bars = ax.barh(df_price["price_tier"], df_price["avg_concurrent_m"], color=colors, height=0.58)
    ax.invert_yaxis()
    ax.set_xlim(0, df_price["avg_concurrent_m"].max() * 1.22)
    ax.set_xlabel("Avg Monthly Concurrent Players (Millions, 2024-2025)")
    ax.set_title("Free-to-Play (1.81M) & Budget (<$10, 0.92M) Lead 2024-2025 Volume", loc="left", fontweight="bold", pad=12, fontsize=11)
    for bar, val in zip(bars, df_price["avg_concurrent_m"]):
        ax.text(val + df_price["avg_concurrent_m"].max() * 0.02, bar.get_y() + bar.get_height() / 2, f"{val:.2f}M", va="center", fontsize=9.5, fontweight="bold")
    fig.text(0.01, 0.01, "Semi-additive safe KPI: monthly SUM(avg_players) averaged across 21 months (Jan 2024 - Sep 2025)", fontsize=8, color=SLATE)
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    fig.savefig(PREVIEWS_DIR / "02_players_by_price_tier.png", dpi=150)
    plt.close(fig)

    # ------------------------------------------------------------------
    # Chart 3: Genre Group Engagement & Weighted Positive Review % (2024-2025)
    # ------------------------------------------------------------------
    df_genre = con.execute(f"""
        WITH monthly AS (
            SELECT d.date_key, gn.genre_group, SUM(f.avg_players) AS m_avg
            FROM read_parquet('{fact}') f
            JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
            JOIN read_parquet('{d_genre}') gn ON f.genre_key = gn.genre_key
            WHERE d.year >= 2024
            GROUP BY 1, 2
        ),
        rev AS (
            SELECT gn.genre_group,
                   ROUND(100.0 * SUM(dg.positive_reviews) / NULLIF(SUM(dg.total_reviews), 0), 1) AS pos_review_pct,
                   COUNT(DISTINCT dg.game_key) AS games
            FROM read_parquet('{d_game}') dg
            JOIN read_parquet('{d_genre}') gn ON dg.primary_genre = gn.primary_genre
            WHERE dg.game_key > 0
            GROUP BY 1
        )
        SELECT m.genre_group, ROUND(AVG(m.m_avg) / 1e6, 3) AS avg_concurrent_m,
               coalesce(r.pos_review_pct, 0) AS pos_review_pct, coalesce(r.games, 0) AS games
        FROM monthly m
        LEFT JOIN rev r ON m.genre_group = r.genre_group
        GROUP BY 1, 3, 4
        ORDER BY avg_concurrent_m DESC
    """).fetchdf()

    fig, ax = plt.subplots(figsize=(10.0, 4.5))
    g_colors = [TEAL if i < 2 else (LIGHT if "Unknown" in g else SLATE) for i, g in enumerate(df_genre["genre_group"])]
    bars = ax.barh(df_genre["genre_group"], df_genre["avg_concurrent_m"], color=g_colors, height=0.58)
    ax.invert_yaxis()
    ax.set_xlim(0, df_genre["avg_concurrent_m"].max() * 1.32)
    ax.set_xlabel("Avg Monthly Concurrent Players (Millions, 2024-2025)")
    ax.set_title("Action & Shooters Drive 2.62M Players; Indie Leads Quality (93.4%)", loc="left", fontweight="bold", pad=12, fontsize=11)
    for bar, (_, row) in zip(bars, df_genre.iterrows()):
        lbl = f"{row['avg_concurrent_m']:.2f}M  ({row['pos_review_pct']:.1f}% pos. reviews)" if row["pos_review_pct"] > 0 else f"{row['avg_concurrent_m']:.2f}M  (Delisted)"
        ax.text(row["avg_concurrent_m"] + df_genre["avg_concurrent_m"].max() * 0.02, bar.get_y() + bar.get_height() / 2, lbl, va="center", fontsize=9)
    fig.text(0.01, 0.01, "Review % computed as SUM(positive_reviews) / SUM(total_reviews) across matched catalog titles (never AVG of ratios).", fontsize=8, color=SLATE)
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    fig.savefig(PREVIEWS_DIR / "03_players_by_genre_group.png", dpi=150)
    plt.close(fig)

    # ------------------------------------------------------------------
    # Chart 4: Post-Launch Player Retention Curve (Months 0 to 24 by Price Tier)
    # ------------------------------------------------------------------
    df_ret = con.execute(f"""
        WITH cohort AS (
            SELECT
                pt.price_tier,
                f.months_since_release AS m,
                SUM(f.avg_players) AS sum_avg
            FROM read_parquet('{fact}') f
            JOIN read_parquet('{d_game}') dg ON f.game_key = dg.game_key
            JOIN read_parquet('{d_price}') pt ON f.price_tier_key = pt.price_tier_key
            WHERE dg.release_year BETWEEN 2018 AND 2023
              AND f.months_since_release BETWEEN 0 AND 24
              AND pt.price_tier IN ('Free-to-Play ($0)', 'Mid-Tier ($10-$29.99)', 'Premium ($30-$59.99)')
            GROUP BY 1, 2
        ),
        base AS (
            SELECT price_tier, sum_avg AS m0_avg FROM cohort WHERE m = 0
        )
        SELECT c.price_tier, c.m, ROUND(100.0 * c.sum_avg / b.m0_avg, 1) AS retention_pct
        FROM cohort c
        JOIN base b ON c.price_tier = b.price_tier
        ORDER BY c.price_tier, c.m
    """).fetchdf()

    fig, ax = plt.subplots(figsize=(10.0, 4.5))
    tier_styles = {
        "Free-to-Play ($0)": (AMBER, "-", 2.3),
        "Mid-Tier ($10-$29.99)": (TEAL, "-", 2.2),
        "Premium ($30-$59.99)": (SLATE, "--", 1.8),
    }
    for tier, (col, ls, lw) in tier_styles.items():
        sub = df_ret[df_ret["price_tier"] == tier]
        if not sub.empty:
            ax.plot(sub["m"], sub["retention_pct"], color=col, ls=ls, lw=lw, label=tier)
    ax.axvline(12, color=RED, ls=":", lw=1.2)
    ax.text(12.3, ax.get_ylim()[1] * 0.85, "Month 12\nbenchmark", color=RED, fontsize=8.5)
    ax.set_ylim(bottom=0)
    ax.set_xlim(0, 24)
    ax.set_xlabel("Months Since Release (2018-2023 Release Cohorts)")
    ax.set_ylabel("Player Retention (% of Launch Month M0)")
    ax.yaxis.set_major_formatter(mtick.PercentFormatter())
    ax.set_title("Post-Launch Retention Decay: Comparing 24-Month Player Staying Power by Price Tier", loc="left", fontweight="bold", pad=12)
    ax.legend(frameon=False, loc="upper right")
    ax.grid(axis="y", color="#edf2f7", lw=0.8)
    fig.text(0.01, 0.01, "Ratio of sums: SUM(avg_players at Month M) / SUM(avg_players at Month 0) for games released 2018-2023.", fontsize=8, color=SLATE)
    plt.tight_layout(rect=[0, 0.04, 1, 1])
    fig.savefig(PREVIEWS_DIR / "04_post_launch_retention_curve.png", dpi=150)
    plt.close(fig)

    # ------------------------------------------------------------------
    # Benchmark KPI Summary for Power BI Reconciliation
    # ------------------------------------------------------------------
    kpis = con.execute(f"""
        WITH monthly_all AS (
            SELECT d.date_key, d.year, SUM(f.avg_players) AS m_avg
            FROM read_parquet('{fact}') f
            JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
            GROUP BY 1, 2
        )
        SELECT
            (SELECT COUNT(*) FROM read_parquet('{fact}')) AS fact_rows,
            (SELECT COUNT(DISTINCT game_key) FROM read_parquet('{fact}')) AS active_tracked_games,
            (SELECT ROUND(AVG(m_avg), 0) FROM monthly_all WHERE year = 2025) AS avg_concurrent_2025,
            (SELECT ROUND(AVG(m_avg), 0) FROM monthly_all WHERE year = 2024) AS avg_concurrent_2024,
            (SELECT MAX(peak_players) FROM read_parquet('{fact}')) AS all_time_single_game_peak,
            (SELECT ROUND(100.0 * SUM(positive_reviews) / NULLIF(SUM(total_reviews), 0), 2)
             FROM read_parquet('{d_game}') WHERE catalog_status = 'Matched in Store Catalog') AS weighted_pos_review_pct,
            (SELECT ROUND(100.0 * SUM((dg.catalog_status = 'Matched in Store Catalog')::INT) / COUNT(*), 2)
             FROM read_parquet('{fact}') f JOIN read_parquet('{d_game}') dg ON f.game_key = dg.game_key) AS catalog_matched_row_pct
    """).fetchdf().to_dict(orient="records")[0]

    top_games_2025 = con.execute(f"""
        SELECT dg.game_name, gn.primary_genre, pt.price_tier,
               ROUND(AVG(f.avg_players), 0) AS avg_concurrent_2025,
               MAX(f.peak_players) AS max_peak_2025
        FROM read_parquet('{fact}') f
        JOIN read_parquet('{d_date}') d ON f.date_key = d.date_key
        JOIN read_parquet('{d_game}') dg ON f.game_key = dg.game_key
        JOIN read_parquet('{d_genre}') gn ON f.genre_key = gn.genre_key
        JOIN read_parquet('{d_price}') pt ON f.price_tier_key = pt.price_tier_key
        WHERE d.year = 2025
        GROUP BY 1, 2, 3
        ORDER BY avg_concurrent_2025 DESC
        LIMIT 10
    """).fetchdf().to_dict(orient="records")

    summary = {
        "power_bi_reconciliation_kpis": kpis,
        "top_10_games_2025": top_games_2025,
        "charts_generated": [
            "dashboard/previews/01_monthly_player_trend.png",
            "dashboard/previews/02_players_by_price_tier.png",
            "dashboard/previews/03_players_by_genre_group.png",
            "dashboard/previews/04_post_launch_retention_curve.png",
        ],
    }
    (DASHBOARD_DIR / "kpi_benchmarks.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    print(json.dumps(generate_audit_charts(), indent=2))
