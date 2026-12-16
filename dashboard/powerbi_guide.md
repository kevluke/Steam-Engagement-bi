# Power BI Desktop Build Guide & Reconciliation Checklist

This guide walks you step by step from the **Gold Parquet Star Schema** (`data/gold/*.parquet`) to a presentation-ready **Power BI Desktop** dashboard that passes every criterion in the course **Dashboard Review Checklist (Days 5–6)**.

---

## 1. Connect Power BI Desktop to the Gold Layer (Never Raw Data)

1. Open **Power BI Desktop**.
2. Click **Home → Get Data → More → File → Parquet** (or **Folder** pointed at `data/gold/` and load each table separately).
3. Load these **7 Gold Parquet files** from `data/gold/`:
   - `fact_monthly_players.parquet` *(Fact table — 611,030 rows)*
   - `dim_date.parquet` *(160 rows)*
   - `dim_game.parquet` *(6,725 rows)*
   - `dim_genre.parquet` *(28 rows)*
   - `dim_price_tier.parquet` *(6 rows)*
   - `data_quality_report.parquet` *(Audit table — 18 rows, disconnected)*
   - `gold_reconciliation_audit.parquet` *(Audit table — 4 rows, disconnected)*
4. **Do NOT load** `data/bronze/*.csv` or `data/silver/*.parquet` into Power BI.

---

## 2. Configure the Star Schema Relationships (Model View)

Create **single-direction (`1:*`)** relationships from each dimension to `fact_monthly_players`:

```mermaid
erDiagram
    dim_date ||--o{ fact_monthly_players : "date_key (1:*)"
    dim_game ||--o{ fact_monthly_players : "game_key (1:*)"
    dim_genre ||--o{ fact_monthly_players : "genre_key (1:*)"
    dim_price_tier ||--o{ fact_monthly_players : "price_tier_key (1:*)"
```

- **Mark Date Table:** Select `dim_date` → **Table tools → Mark as date table** → choose `activity_month` (required for `SAMEPERIODLASTYEAR` time-intelligence DAX).
- **Sort Price Tiers Logically:** Select `dim_price_tier[price_tier]` → **Column tools → Sort by column → `sort_order`** so tiers display from `Free-to-Play ($0)` to `AAA ($60+)` instead of alphabetically.
- **Hide Foreign Keys in Report View:** Hide `date_key`, `game_key`, `genre_key`, and `price_tier_key` on `fact_monthly_players` so report users always slice by dimension attributes.
- Leave `data_quality_report` and `gold_reconciliation_audit` **unconnected** as standalone trust/governance tables.

---

## 3. Add the Semantic Layer (DAX Measures)

1. Click **Modeling → New Table** and create a clean measure holder: `_Measures = { 0 }` (then hide the dummy column).
2. Copy the DAX measures from [`dashboard/dax_measures.dax`](./dax_measures.dax) into `_Measures`.
3. **Key Modelling Rule Demonstrated:**
   - **Semi-additive safety:** `Avg Monthly Concurrent Players` averages monthly totals across `VALUES(dim_date[date_key])` so selecting a full year shows the true average monthly concurrent player base rather than summing 12 months together.
   - **Ratio of sums:** `Weighted Positive Review %`, `Free-to-Play Player Share %`, and `12-Month Retention Ratio %` always use `DIVIDE(SUM(...), SUM(...))` — never `AVERAGE()` of percentages.

---

## 4. Reconcile Power BI Against Verified Gold Benchmarks

Before designing visuals, place these KPI cards on a test page (with no slicers applied, except Year where noted) and confirm they match our DuckDB Gold benchmarks **to the exact number**:

| Measure | Filter Context | Expected Verified Value |
|---|---|---:|
| `COUNTROWS(fact_monthly_players)` | All years | **611,030** |
| `Active Tracked Games` | All years | **6,724** |
| `Avg Monthly Concurrent Players` | `dim_date[year] = 2025` | **3,549,495** |
| `Avg Monthly Concurrent Players` | `dim_date[year] = 2024` | **3,550,660** |
| `Max Single-Game Peak` | All years | **3,236,027** |
| `Weighted Positive Review %` | `catalog_status = Matched` | **87.29%** |
| `Catalog Matched Share %` | All years | **94.50%** |
| `Audit SteamCharts Pass Rate %` | Disconnected audit table | **99.80%** (`611,030 / 612,265`) |
| `Audit Reconciliation Status` | Disconnected audit table | **PASS (100% Reconciled)** |

---

## 5. Recommended 3-Page Dashboard Layout

### Page 1 — Executive Market Overview (*"Where are Steam players spending their time?"*)
- **Top Slicer Bar:** `Year` (`dim_date[year]`), `Genre Group` (`dim_genre[genre_group]`), `Price Tier` (`dim_price_tier[price_tier]`), `Catalog Status` (`dim_game[catalog_status]`).
- **Top KPI Row (4 Cards with Benchmarks):**
  1. `Avg Monthly Concurrent Players` (with `YoY Player Growth %` callout)
  2. `Active Tracked Games`
  3. `Free-to-Play Player Share %` (vs. `Paid Games Player Share %`)
  4. `Weighted Positive Review %`
- **Main Visual (Top Left, 60% width):** Line chart — `Avg Monthly Concurrent Players` over `dim_date[activity_month]`, legend split by Free-to-Play vs. Paid (matches preview `01_monthly_player_trend.png`).
- **Supporting Visual (Top Right, 40% width):** Sorted horizontal bar chart — `Avg Monthly Concurrent Players` by `dim_price_tier[price_tier]` (matches preview `02_players_by_price_tier.png`).
- **Bottom Visual (Full Width):** Sorted horizontal bar chart with **drill-down hierarchy** (`dim_genre[genre_group]` → `dim_genre[primary_genre]` → `dim_game[game_name]`) showing `Avg Monthly Concurrent Players` and tooltip `Weighted Positive Review %` (matches preview `03_players_by_genre_group.png`).

### Page 2 — Publisher Launch & Retention Strategy (*"Which price tiers and genres retain players after launch?"*)
- **Slicers:** `Release Cohort` (`dim_game[release_cohort]`), `Genre Group`, `Platform Support` (`dim_game[platform_support]`), `Uses AI` (`dim_game[uses_ai]`).
- **Main Visual:** Line chart — `months_since_release` (`0` to `24`) on X-axis vs. `Retention % of Launch Month` by `Price Tier` (matches preview `04_post_launch_retention_curve.png`).
- **Supporting Visuals:**
  - Scatter plot: `Active Tracked Games` vs. `Avg Players per Active Game` by `primary_genre` (spotting high-engagement, less-crowded niches).
  - Top-15 Games Table (2025) showing `game_name`, `primary_genre`, `price_tier`, `Avg Monthly Concurrent Players`, `Max Single-Game Peak`, `Weighted Positive Review %`.

### Page 3 — Data Quality & Governance Audit (*"Can stakeholders trust these numbers?"*)
- **Top Audit Cards:** `Audit Bronze SteamCharts Rows` (`612,265`), `Audit Silver SteamCharts Rows` (`611,030`), `Audit Quarantined SteamCharts Rows` (`1,235`), `Audit Reconciliation Status` (`PASS`).
- **Table 1:** `data_quality_report` showing every rule, quality dimension, row count, and `% of Bronze`.
- **Table 2:** `gold_reconciliation_audit` proving Silver-to-Gold exact row and metric equality.
- **Note Card:** Explains the 5.50% `Delisted / Unmatched` rows (354 legacy titles preserved via `LEFT JOIN` rather than silently dropped) and the 6,728 `gain = '-'` launch months cleaned to `NULL`.

---

## 6. Day 5–6 Dashboard Review Checklist (8 / 8 Verification)

| Criterion | How This Design Passes |
|---|---|
| **1. Purpose** | Every page title states the publisher decision (market sizing, pricing/retention strategy, data trust). |
| **2. KPIs** | 4–5 defined KPIs with YoY / prior-tier comparisons and written definitions in `docs/business_question_and_kpis.md`. |
| **3. Chart choice** | Line charts for time/retention trends, sorted horizontal bars for category comparisons; zero pie charts or dual-axis traps. |
| **4. Perception** | 5-second hierarchy: KPI row top, main trend upper-left, restrained accent color (`#0f6e6e` teal + `#c86d1f` amber highlight). |
| **5. Honesty** | All bar axes start at zero; semi-additive concurrency and weighted review ratios prevent misleading averages. |
| **6. Clarity** | Message titles (*"Free-to-Play (1.81M) & Budget (<$10, 0.92M) Lead 2024-2025 Volume"*), direct data labels, minimal gridlines. |
| **7. Trust** | Page 3 exposes Bronze/Silver/Quarantine audit counts, reconciliation status, and source footnotes on every page. |
| **8. Performance** | Reads 6.5 MB ZSTD Parquet Gold tables in Import Mode; sub-second visual cross-filtering. |
