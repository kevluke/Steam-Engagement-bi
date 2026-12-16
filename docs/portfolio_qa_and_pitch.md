# Portfolio Conceptual Q&A & 4-Minute Pitch Script

Prepared directly against the **Day 2 Conceptual Portfolio Questions** and **Day 4 Presentation Brief**.

---

## Part A — Conceptual Portfolio Questions (150–250 Words Each)

### 1. Declare the grain of your main fact table. What can and cannot it answer, and why not a coarser grain?
The grain of `fact_monthly_players` is **one row per tracked Steam game (`game_key`) per calendar month (`date_key`)**, uniquely identified by the composite key `(game_key, date_key)` and verified across all **611,030** rows by automated `pytest` assertions. At this grain, the warehouse accurately answers longitudinal questions: monthly concurrent player trends across 13 years (`Jul 2012 – Sep 2025`), seasonal Steam sale spikes, price-tier market share, genre drill-downs down to individual titles, and **post-launch retention curves** (`months_since_release = 0..24`) comparing Month-12 staying power across release cohorts.

Because the grain is monthly and game-level, it **cannot** answer intraday/hourly peak concurrency (e.g., EU vs. NA prime time), individual player churn or session duration, or actual gross revenue (since Steam does not disclose unit sales or microtransaction spend). Choosing a coarser grain—such as yearly totals or pre-aggregated genre-by-month tables—would destroy our ability to compute `months_since_release` retention cohorts, drill down from Genre to individual games (*Counter-Strike 2*, *Stardew Valley*, *Rust*), or isolate the 354 delisted legacy titles. Because `fact_monthly_players` compresses to just **6.08 MB** in ZSTD Parquet, preserving the atomic monthly game grain carries virtually zero storage or query penalty.

### 2. Design Bronze, Silver, and Gold for your project, and explain how a bug in Silver would be fixed.
Our pipeline enforces a strict three-layer Medallion architecture plus an explicit Quarantine zone:
- **Bronze (`data/bronze/`):** Stores untouched raw CSV snapshots (`steamcharts.csv`, `games.csv`) alongside SHA-256 checksums in `manifest.json`. Bronze is strictly read-only—downstream jobs never overwrite it.
- **Silver (`data/silver/`) & Quarantine (`data/quarantine/`):** DuckDB enforces RFC 4180 CSV parsing (`quote='"', escape='"'`), applies 7 explicit rules per source (e.g., `positive_avg_players`, `non_playtest_release`, `plausible_price <= $200`), routes failed rows with `failed_rules` reasons to Quarantine (`1,235` SteamCharts + `8,157` Games rows), cleans structural nulls (`gain = '-'` → `NULL` without dropping launch months), prunes unused HTML/URL columns (shrinking `games.csv` **96×** from 534.4 MB to 5.56 MB ZSTD Parquet), and asserts `bronze = quarantined + duplicates + silver`.
- **Gold (`data/gold/` & `steam_warehouse.duckdb`):** Builds a Kimball Star Schema (`fact_monthly_players` + `dim_date`, `dim_game`, `dim_genre`, `dim_price_tier`) using `LEFT JOIN` with `-1` Unknown members so 354 delisted games reconcile 100% with Silver.

**How a bug in Silver is fixed:** Suppose we discover a Silver bug (for example, the price-tier cap `$200` wrongly quarantined a legitimate enterprise bundle, or a genre parsing rule dropped a secondary tag). Because Bronze is untouched and both Silver and Gold builds are **idempotent**, we fix the single SQL rule in `src/pipeline/build_silver.py`, re-run `python -m src.pipeline.run` (completes in **8.4 seconds**), and run `pytest -v` to confirm every row and sum re-reconciles cleanly—with zero manual patches or data loss.

### 3. Would your project benefit from an open table format (Delta Lake / Iceberg)?
For this static batch portfolio dataset (572 MB raw CSV, 6.5 MB Gold Parquet, single-user refresh), plain ZSTD Parquet files plus DuckDB are simpler and faster without adding transaction-log overhead. However, if this platform moved into **production** with monthly incremental Steam API scrapes, an open table format like **Delta Lake or Apache Iceberg** would deliver three concrete benefits:
1. **ACID Transactions & Atomic Overwrites:** Monthly appends or partition backfills would never leave Power BI reading half-written Parquet files if a job failed mid-run.
2. **Time Travel & Historical Price Auditing:** Because `games.csv` is currently a point-in-time snapshot (causing delisted games like *GTA V Legacy* to appear at `$0`), Delta/Iceberg time travel—combined with SCD Type 2 `dim_game` snapshots—would let analysts query exact historical prices and review counts as of any past release month.
3. **Compliance & Selective Deletes:** While our dataset has no PII today, if a publisher later joined Steam player accounts or telemetry (personal data under GDPR), Delta/Iceberg `DELETE` / `MERGE` operations would enable auditable right-to-erasure compliance without rewriting entire immutable archives manually.

### 4. Compare a warehouse-only vs. lakehouse architecture for this project.
- **Cost:** A cloud warehouse-only design (e.g., Snowflake/BigQuery) bills for storage plus compute clusters and forces ingestion of semi-structured JSON/raw logs into proprietary tables. Our local lakehouse pattern (Parquet on object/file storage + DuckDB) costs **€0**, compresses 572 MB CSV / 1.09 GB JSON down to **11.8 MB** Silver Parquet, and runs in **8.4 seconds**.
- **Flexibility:** A lakehouse keeps raw files (`bronze/`), quarantined anomalies (`quarantine/`), and ML-ready feature tables in open Parquet readable by DuckDB, Python, Spark, and Power BI without vendor lock-in—essential if the publisher later adds ML churn prediction (Day 7) or ingests `games.json` nested tags.
- **Governance:** Traditional warehouses shine at mature row/column RBAC and SQL lineage out of the box, whereas a lakehouse requires disciplined engineering controls—which we implemented via immutable Bronze checksums, automated Data Quality reports, `pytest` gates, and Power BI Page 3 audit transparency.
- **Team Skills:** Our DuckDB + SQL + Power BI lakehouse aligns directly with SQL/Python analytics skills while preserving a seamless SQL migration path to Databricks or Fabric if volume ever grows 1,000×.

---

## Part B — 4-Minute Presentation / Pitch Structure (Day 4 §6.7)

| Minute | Slide Focus | Key Numbers & Talking Points |
|---|---|---|
| **1 · Business Question** | Stakeholder, decision, metric | *"Helping an indie/AA publisher pick genres and price tiers that maximize 12–24 month player retention on Steam using 13 years of concurrent player history + Store catalog."* |
| **2 · Data & Coverage** | Two sources + profiling proof | `steamcharts.csv` (37.9 MB, 612K rows) ⋈ `games.csv` (534.4 MB, 155K games) on `steam_appid`. **Verified 94.49% row / 94.74% key coverage**; caught 354 delisted titles (*GTA III*, *Crysis*) and an RFC 4180 CSV escape bug early. |
| **3 · Architecture & Quality** | Medallion diagram + audit proof | **AWS S3 (`s3://steam-monthly-avg-players/`)** Medallion lake: Immutable Bronze → Quarantine (9,392 bad/playtest rows with reasons) + Silver (**96× compression** to 5.56 MB Parquet) → DuckDB Star Schema (`fact_monthly_players` + 4 dims with `-1` unknown members) → 5-page dark-theme **Looker Studio** dashboard. **8.4s runtime, 10/10 pytest passing, 100% reconciled.** *(ADR-003 explains why operational MongoDB was intentionally kept out of the batch BI path.)* |
| **4 · Insights, Risks & Decisions** | Executive charts + takeaways | **3.55M** sustained concurrent players in 2024–2025; F2P (`1.81M`) & Budget (`0.92M`) lead volume; **Mid-Tier (`$10–$29.99`) retains ~84% in Month 1 vs. ~57% for Premium**; Action leads volume (`2.62M`) while Indie leads review quality (`93.4%`). Top risks (snapshot pricing, delisted games) explicitly mitigated on Dashboard Page 3. |
