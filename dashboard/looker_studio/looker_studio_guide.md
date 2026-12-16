# Looker Studio (Google Data Studio) Build Guide

This guide walks you step by step from our **5 verified Gold CSV marts** in `dashboard/looker_studio/` to a clean, interactive 3-page **Looker Studio** dashboard that satisfies every requirement of the **Days 5–6 Dashboard Review Checklist**.

---

## 1. Upload the 5 Gold CSV Files to Looker Studio

1. Go to [https://lookerstudio.google.com](https://lookerstudio.google.com) and click **Create → Report**.
2. In **Add data to report**, choose **File Upload** (or upload the CSVs to **Google Sheets** first if you prefer auto-refreshable sheets).
3. Upload all 5 files from `dashboard/looker_studio/`:
   - `01_monthly_kpi_summary.csv` *(Main trends, price tiers, genres, catalog status — ~11K rows)*
   - `02_retention_cohorts.csv` *(Months 0–24 post-launch retention curves)*
   - `03_game_leaderboard.csv` *(6,724 games with review ratios, platforms & AI disclosure)*
   - `04_data_quality_report.csv` *(Bronze / Quarantine / Silver audit metrics)*
   - `05_reconciliation_audit.csv` *(Silver-to-Gold reconciliation checks)*
4. **Verify Data Types once uploaded:**
   - In `01_monthly_kpi_summary`: confirm `activity_month` is **Date (`YYYYMMDD`)**, `year` is **Number**, and `total_avg_players` is **Number**.
   - In `02_retention_cohorts`: confirm `months_since_release` is **Number** (set as a Dimension on the X-axis).

---

## 2. Create Your Semantic-Layer Calculated Fields (SUM / SUM & Semi-Additive Safe)

Go to **Resource → Manage added data sources → Edit → Add a Field**:

### On `01_monthly_kpi_summary`:
1. **`Avg Monthly Concurrent Players`** *(Semi-additive safe across any date range!)*
   ```sql
   SUM(total_avg_players) / COUNT_DISTINCT(activity_month)
   ```
   > **Why this matters:** Summing concurrent players across 12 months would inflate the player base 12×. Dividing by `COUNT_DISTINCT(activity_month)` gives the exact average monthly concurrent player base whether the user picks 1 month, 1 year, or all 13 years.

2. **`Free-to-Play Player Share %`** *(Format as Percent)*
   ```sql
   SUM(CASE WHEN monetisation_type = "Free-to-Play" THEN total_avg_players ELSE 0 END) / SUM(total_avg_players)
   ```

3. **`Catalog Matched Share %`** *(Format as Percent)*
   ```sql
   SUM(CASE WHEN catalog_status = "Matched in Store Catalog" THEN active_games ELSE 0 END) / SUM(active_games)
   ```

### On `02_retention_cohorts`:
4. **`Weighted Cohort Retention %`** *(Format as Percent — SUM over SUM, never AVG of percentages!)*
   ```sql
   SUM(sum_avg_players) / SUM(m0_baseline_avg_players)
   ```

### On `03_game_leaderboard`:
5. **`Weighted Positive Review %`** *(Format as Percent — SUM over SUM, never AVG of game ratings!)*
   ```sql
   SUM(positive_reviews) / SUM(total_reviews)
   ```

---

## 3. Reconcile Looker Studio Against Verified Gold Numbers

Before styling, drop these Scorecards onto a quick check row (no filters except Year where stated) and confirm **100% match** with our DuckDB Gold layer:

| Scorecard Metric | Data Source & Filter | Expected Exact Value |
|---|---|---:|
| `Avg Monthly Concurrent Players` | `01_monthly_kpi_summary`, `year = 2025` | **3,549,495** |
| `Avg Monthly Concurrent Players` | `01_monthly_kpi_summary`, `year = 2024` | **3,550,660** |
| `MAX(max_single_game_peak)` | `01_monthly_kpi_summary`, All years | **3,236,027** |
| `Catalog Matched Share %` | `01_monthly_kpi_summary`, All years | **94.50%** |
| `COUNT_DISTINCT(steam_appid)` | `03_game_leaderboard`, All games | **6,724** |
| `Weighted Positive Review %` | `03_game_leaderboard`, `catalog_status = Matched in Store Catalog` | **87.29%** |

---

## 4. Build the 3-Page Dashboard (Matches `dashboard/previews/01..04.png`)

### Page 1 — Executive Market Overview (*Source: `01_monthly_kpi_summary` + `03_game_leaderboard`*)
- **Top Filter Controls (Drop-down lists):** `year`, `genre_group`, `price_tier`, `catalog_status`.
- **Top KPI Row (4 Scorecards):**
  1. `Avg Monthly Concurrent Players` *(turn on Comparison date range = Previous year)*
  2. `Free-to-Play Player Share %`
  3. `Catalog Matched Share %` (`94.50%`)
  4. `Weighted Positive Review %` (`87.29%` — from `03_game_leaderboard`)
- **Chart 1 (Top Left, Time Series Line Chart):**
  - Dimension: `activity_month` · Breakdown dimension: `monetisation_type` · Metric: `Avg Monthly Concurrent Players`.
  - Title: *"Steam Concurrent Players Grew Steadily Through 2025, Anchored by Free-to-Play Titles"*
- **Chart 2 (Top Right, Horizontal Bar Chart):**
  - Dimension: `price_tier` · Metric: `Avg Monthly Concurrent Players` · Sort by `price_tier_sort` (Ascending) · Filter: `year >= 2024`.
  - Set X-axis min = `0`, enable Data Labels.
  - Title: *"Free-to-Play (1.81M) & Budget (<$10, 0.92M) Lead 2024–2025 Volume"*
- **Chart 3 (Bottom Full Width, Horizontal Bar Chart with Drill-Down):**
  - Dimension: `genre_group` → turn on **Drill down** → add `primary_genre` · Metric: `Avg Monthly Concurrent Players` · Sort descending · X-axis min = `0`.
  - Title: *"Action & Shooters Drive 2.62M Players; Click to Drill Down by Sub-Genre"*

### Page 2 — Publisher Retention & Game Strategy (*Sources: `02_retention_cohorts` & `03_game_leaderboard`*)
- **Filter Controls:** `genre_group`, `price_tier`, `platform_support`, `ai_disclosure_flag`.
- **Chart 4 (Top Full Width, Line Chart — Source: `02_retention_cohorts`):**
  - Dimension: `months_since_release` (Sort Ascending `0` to `24`) · Breakdown dimension: `price_tier` (filter to `Free-to-Play ($0)`, `Mid-Tier ($10-$29.99)`, `Premium ($30-$59.99)`) · Metric: `Weighted Cohort Retention %`.
  - Y-axis min = `0%`.
  - Title: *"Mid-Tier ($10–$29.99) Retains ~84% in Month 1 vs. ~57% for Premium Titles"*
- **Table (Bottom Full Width — Source: `03_game_leaderboard`):**
  - Columns: `game_name`, `primary_genre`, `price_tier`, `avg_concurrent_2025`, `max_peak_2025`, `Weighted Positive Review %`, `ai_disclosure_flag`.
  - Sort by `avg_concurrent_2025` descending (Top 10 starts with *Counter-Strike 2*, *PUBG*, *Rust*, *Wallpaper Engine*, *GTA V Legacy*, *Stardew Valley*).

### Page 3 — Data Quality & Governance Audit (*Sources: `04_data_quality_report` & `05_reconciliation_audit`*)
- **Audit Scorecards (from `04_data_quality_report` with metric filters):**
  - SteamCharts Bronze Rows: **`612,265`** · Clean Silver Rows: **`611,030` (99.80%)** · Quarantined: **`1,235` (0.20%)** · Games Quarantined: **`8,157` (5.25%)**.
- **Table 1 (`04_data_quality_report`):** `dataset`, `metric`, `row_count`, `dimension`, `pct_of_bronze`.
- **Table 2 (`05_reconciliation_audit`):** `check_name`, `source_value`, `target_value`, `passed`, `audited_at_utc`.
- **Footer Note (on every page):** *"Source: Gold Layer (DuckDB Star Schema from SteamCharts + Steam Store Catalog, Jul 2012 – Sep 2025) | 100% Reconciled."*

---

## 5. Export for Portfolio Submission
- Click **Share → Download report** to save a crisp multi-page **PDF** for your portfolio hand-in, and click **Share → Anyone with the link can view** if your lecturer accepts a live link.
