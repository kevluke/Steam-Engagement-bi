# Steam Player Analysis — Big Data & BI Platform

An end-to-end Big Data engineering and Business Intelligence platform analysing 13 years of Steam concurrent player activity (`Jul 2012 – Sep 2025`), commercial pricing dynamics, genre satisfaction, and 24-month post-launch player retention.

**Live Interactive Dashboard (5 Pages):** [Open Steam Player Engagement & Retention BI Dashboard](https://datastudio.google.com/reporting/d7276c4e-e5df-479d-a860-9bfc11d8994d/page/VdfFG)  
**Executed Portfolio Notebook:** [`notebooks/Steam_BI_Portfolio_Pipeline.ipynb`](notebooks/Steam_BI_Portfolio_Pipeline.ipynb) · **Cloud Data Lake:** `s3://steam-monthly-avg-players/` (`eu-north-1`)

---

## 1. Project Overview

Steam Player Analysis integrates longitudinal monthly concurrency records from **SteamCharts** with storefront catalog metadata from the **Steam Games Store** dataset (`572.3 MB` raw CSV; `1.12 GB` including companion JSON).

The platform implements a hybrid local-cloud **Medallion architecture** (`Bronze → Quarantine / Silver → DuckDB Gold Star Schema → Looker Studio`), combining immutable raw snapshotting, rule-based quarantine auditing, columnar ZSTD Parquet compression, Kimball dimensional modelling, private AWS S3 cloud storage, direct DuckDB-over-S3 SQL verification, and automated `pytest` validation.

---

## 2. Business Question & Analytical Objectives

> *"To help an **indie/AA PC game publisher** decide **which genres, price tiers, and launch strategies maximize long-term player retention**, we measure **monthly average & peak concurrent players, 12–24 month post-launch retention, and weighted positive review rate** by **genre group, price tier, release cohort, and catalog status** over **Jul 2012 – Sep 2025**, using **SteamCharts monthly player activity** and the **Steam Games Store catalog**."*

Key objectives addressed by the warehouse and BI layer:
- Track long-term Steam concurrency growth across Pre-COVID, COVID Boom, and Post-COVID market eras.
- Compare player scale and engagement across Free-to-Play (`$0`) and paid pricing tiers (`Budget`, `Mid-Tier`, `Premium`, `AAA`).
- Quantify 24-month post-launch player retention decay (`months_since_release = 0..24`) across release cohorts.
- Measure genre engagement alongside true weighted player sentiment (`SUM(positive_reviews) / SUM(total_reviews)`).
- Preserve delisted legacy editions transparently via `LEFT JOIN` rather than silently dropping historical player activity.
- Maintain 100% row-count and metric reconciliation from raw Bronze CSVs through AWS S3 Gold Parquet to live BI visuals.

---

## 3. Technology Stack

| Component | Technology | Role in Pipeline |
|---|---|---|
| Orchestration & ETL | **Python 3.11** | Modular pipeline runner (`src/pipeline/run.py`) and configuration |
| Analytical Engine | **DuckDB 2.0** | Vectorised SQL transforms, Star Schema warehouse, direct `s3://` verification (`httpfs`) |
| Columnar Storage | **Apache Parquet (ZSTD)** | Compressed Silver, Quarantine, and Gold analytical tables |
| Cloud Data Lake | **AWS S3 (`eu-north-1`)** | Private Medallion object store (`s3://steam-monthly-avg-players/`) with SSE-S3 encryption |
| Cloud Sync SDK | **boto3 & python-dotenv** | Idempotent S3 sync skipping unchanged files via size checks and local `.env` credentials |
| Live BI & Visualisation | **Google Looker Studio** | 5-page dark-theme interactive dashboard with semi-additive & `SUM/SUM` calculated fields |
| Enterprise BI Semantic Layer | **Power BI DAX Blueprint** | Ready-to-import Star Schema guide (`dashboard/powerbi_guide.md`) and DAX measures (`dax_measures.dax`) |
| Quality & Testing | **pytest** | 11 automated tests covering reconciliation, grain uniqueness, FK integrity, idempotency, and S3 manifest |
| Audit Charts & Reporting | **Matplotlib & Jupyter** | Gold-backed verification plots and top-to-bottom executed hand-in notebook |
| Version Control | **Git & GitHub** | Reproducible repository excluding raw datasets and local secrets |

*(See [`ADR-001`](docs/adr/0001-duckdb-parquet-medallion-stack.md) for why DuckDB + Parquet was chosen over Apache Spark for `< 1 GB` data, and [`ADR-003`](docs/adr/0003-aws-s3-cloud-lake-and-nosql-tradeoff.md) for why operational MongoDB was intentionally excluded from the batch BI path.)*

---

## 4. System Architecture

The platform follows a batch-oriented, hybrid local-cloud **Medallion architecture**:

```mermaid
flowchart LR
    S["1. Raw Sources<br/>steamcharts.csv (37.9 MB)<br/>games.csv (534.4 MB)"] --> B["2. Bronze (Immutable)<br/>data/bronze/ + AWS S3 bronze/<br/>SHA-256 manifest.json"]
    B --> Q["3a. Quarantine<br/>quarantine/*.parquet<br/>Failed rows + failed_rules"]
    B --> SI["3b. Silver (Clean)<br/>silver/*.parquet<br/>Typed, pruned, deduped (11.2 MB)"]
    SI --> G["4. DuckDB Gold Star Schema<br/>gold/*.parquet + S3 gold/<br/>fact_monthly_players + 4 dims (6.4 MB)"]
    G --> BI["5. Looker Studio BI<br/>5-Page Dark Interactive Dashboard<br/>+ Data Quality Audit"]
```

- **Bronze (`bronze/`):** Untouched raw source extracts plus SHA-256 checksums in [`data/bronze/manifest.json`](data/bronze/manifest.json). Strictly read-only so any downstream rule change can be re-run cleanly.
- **Quarantine (`quarantine/`):** Captures every rejected row along with an explicit `failed_rules` array and `quarantine_reason` string so zero records vanish silently.
- **Silver (`silver/`):** Typed, `snake_case`, deduplicated ZSTD Parquet tables with heavy raw media/HTML URL columns pruned.
- **Gold (`gold/`):** Kimball Star Schema built in `data/steam_warehouse.duckdb`, exported to Parquet, synced to **AWS S3 (`s3://steam-monthly-avg-players/`)**, and exposed via 5 reconciled CSV marts to **Looker Studio**.

### Cloud Medallion Lake Evidence (`s3://steam-monthly-avg-players/`)

![AWS S3 Medallion Bucket](docs/evidence/aws_s3_medallion_bucket.png)

---

## 5. Data Sources & Join Coverage

| Source | File | Format & Size | Records | Columns | Grain & Join Key |
|---|---|---|---:|---:|---|
| SteamCharts | `steamcharts.csv` | CSV · `37.89 MB` | `612,265` | `7` | 1 row per `(steam_appid, month)` (`Jul 2012 – Sep 2025`) |
| Steam Store Catalog | `games.csv` *(companion `games.json`: `1,085 MB`)* | CSV · `534.40 MB` | `155,369` | `46` | 1 row per `AppID` (`steam_appid` ↔ `AppID`) |

**Key Integration Findings ([`src/pipeline/profile_sources.py`](src/pipeline/profile_sources.py)):**
- **Join Key Coverage:** `94.49%` of SteamCharts rows (`578,547 / 612,265`) and `94.74%` of distinct games (`6,375 / 6,729`) match the live Steam Store catalog.
- **Delisted Title Preservation:** The remaining `354` unmatched games (`33,718` rows, `5.50%`) are legacy or delisted storefront editions (e.g., *Grand Theft Auto III*, *Crysis*, *Mass Effect 2 (2010 Edition)*, *DOOM II*). Using `LEFT JOIN` with `-1` Unknown dimension members keeps 100% of historical player activity reconciled while letting users filter `Matched in Store Catalog` vs. `Delisted / Unmatched`.
- **RFC 4180 CSV Escaping Fix:** Initial profiling uncovered a trailing backslash (`support\"`) inside `games.csv` line 63,626 (AppID `551060`). Explicitly setting `quote='"', escape='"'` resolves all 155,369 rows with zero parse errors.

---

## 6. Dataset Summary & Storage Compression

| Metric | SteamCharts Activity | Steam Games Catalog |
|---|---:|---:|
| Bronze input rows | `612,265` | `155,369` |
| Quarantined rows (with reasons) | `1,235` (`0.20%`) | `8,157` (`5.25%`) |
| Duplicates removed | `0` (`0.00%`) | `0` (`0.00%`) |
| Clean Silver rows | `611,030` (`99.80%`) | `147,212` (`94.75%`) |
| Flagged & cleaned (preserved) | `6,728` initial-month `gain = '-'` → `NULL` | `8,439` blank genres → `'Unknown'` + flag |
| Bronze CSV → Silver Parquet size | `37.89 MB` → `6.20 MB` (**6.1× smaller**) | `534.40 MB` → `5.56 MB` (**96× smaller**; **195× vs JSON**) |
| Total Cloud Lake Size (AWS S3) | `563.5 MiB` across `17` objects (`bronze/`, `quarantine/`, `silver/`, `gold/`) | Gold Star Schema Parquet total: **`6.4 MB`** |

*Analytical scope note:* SteamCharts measures **concurrent active players** (average and peak simultaneous players), not unique monthly active users (MAU) or gross revenue. Catalog prices and review counts reflect the point-in-time storefront snapshot (`games.csv`), documented in [`docs/governance_risk_and_ai_log.md`](docs/governance_risk_and_ai_log.md).

---

## 7. Dimensional Data Model (Gold Star Schema)

The Gold warehouse (`data/steam_warehouse.duckdb` & `data/gold/*.parquet`) implements a **Kimball Star Schema** at the atomic grain of **1 row per tracked game per calendar month**:

```mermaid
erDiagram
    dim_date ||--o{ fact_monthly_players : "date_key (1:*)"
    dim_game ||--o{ fact_monthly_players : "game_key (1:*)"
    dim_genre ||--o{ fact_monthly_players : "genre_key (1:*)"
    dim_price_tier ||--o{ fact_monthly_players : "price_tier_key (1:*)"

    fact_monthly_players {
        int date_key FK
        int game_key FK
        int genre_key FK
        int price_tier_key FK
        bigint steam_appid
        double avg_players
        bigint peak_players
        double player_gain
        int months_since_release
    }
    dim_date {
        int date_key PK
        date activity_month
        int year
        varchar market_era
        bool is_steam_major_sale_month
    }
    dim_game {
        int game_key PK
        bigint steam_appid
        varchar game_name
        varchar catalog_status
        varchar release_cohort
        bigint positive_reviews
        bigint total_reviews
        bool uses_ai
    }
    dim_genre {
        int genre_key PK
        varchar primary_genre
        varchar genre_group
    }
    dim_price_tier {
        int price_tier_key PK
        varchar price_tier
        int sort_order
    }
```

- **Surrogate Keys & Unknown Members:** Every dimension includes an integer surrogate key (`*_key`) and an explicit `-1` (`Unknown / Delisted`) member so `fact_monthly_players` contains **zero `NULL` or orphan foreign keys**.
- **Semi-Additive & Ratio Integrity:** Concurrent players are aggregated across multi-month windows using monthly averaging (`SUM(total_avg_players) / COUNT_DISTINCT(activity_month)` in Looker Studio; `AVERAGEX(VALUES(dim_date[date_key]), ...)` in DAX), and all rates (`Weighted Positive Review %`, `Weighted Cohort Retention %`) compute `SUM / SUM` rather than averaging percentages.

---

## 8. Live Interactive Dashboard & Visual Insights

The live **Looker Studio** report ([open dashboard](https://datastudio.google.com/reporting/d7276c4e-e5df-479d-a860-9bfc11d8994d/page/VdfFG)) uses a dark `Constellation` theme across **5 structured pages**:

1. **`Executive`** — Headline scorecards (`2,284,612.41` all-period avg monthly concurrent players, `3,236,027` all-time peak, `50.44%` Free-to-Play share, `87.29%` weighted positive reviews), genre bar chart, summary table (`94.5%` catalog match), `year` / `catalog_status` filters, and `market_era × monetisation_type` breakdown.
2. **`Trends & Mix`** — 13-year monthly concurrency trajectory (`Free-to-Play` vs. `Paid`), sorted `price_tier` engagement bars, and `monetisation_type` donut chart.
3. **`Retention Deep Dive`** — Cohort retention scorecards, 24-month post-launch retention curves by price tier (`2018–2023` cohorts), and retention by genre group.
4. **`Segments & Top Games`** — `genre_group × monetisation_type` pivot matrix, top `primary_genre` grouped column chart, and searchable 2025 game leaderboard with review ratios and AI disclosure flags.
5. **`Data Quality & Audit`** — Live Bronze → Quarantine → Silver rule table and Silver-to-Gold reconciliation pass/fail verification.

### Live Looker Studio Executive View

![Looker Studio Executive Overview](docs/evidence/looker_studio_executive.png)

### Key Analytical Findings (Gold Layer Verification Plots)

- **Sustained Post-COVID Plateau (`3.55M` in 2024 & 2025):** Concurrent volume rose from `<0.5M` (2012) to `3,550,660` (2024) and `3,549,495` (2025).
- **Pricing Scale vs. Retention:** Free-to-Play (`1.81M`) and Budget `<$10` (`0.92M`) lead 2024–2025 volume, while **Mid-Tier (`$10–$29.99`)** retains **~84%** of launch concurrency in Month 1 vs. **~57%** for Premium (`$30–$59.99`), which rebounds in Months 12–18 during seasonal Steam sales.
- **Genre Scale vs. Sentiment:** Action & Shooters lead volume (`2.62M`, `85.9%` positive reviews), while Indie & Free-to-Play leads player satisfaction (`93.4%` weighted positive reviews).

| Market Growth (2012–2025) | Price Tier Engagement (2024–2025) |
| :---: | :---: |
| ![Monthly Player Trend](dashboard/previews/01_monthly_player_trend.png) | ![Price Tier Engagement](dashboard/previews/02_players_by_price_tier.png) |

| Genre Volume & Weighted Review Quality | 24-Month Post-Launch Retention Decay |
| :---: | :---: |
| ![Genre Engagement](dashboard/previews/03_players_by_genre_group.png) | ![Post-Launch Retention](dashboard/previews/04_post_launch_retention_curve.png) |

---

## 9. Data Quality, Reconciliation & Automated Testing

Every pipeline run enforces and records automated quality gates (full output in [`data/gold/data_quality_report.md`](data/gold/data_quality_report.md)):

- **SHA-256 Bronze Provenance:** Recorded in [`data/bronze/manifest.json`](data/bronze/manifest.json) to guarantee immutable source snapshots.
- **Strict Row Reconciliation:** `quarantined + duplicates + silver == bronze` verified with zero unexplained rows on both sources.
- **Explicit Quarantine Auditing:** Every rejected row preserves `failed_rules` and `quarantine_reason` in `data/quarantine/*.parquet`.
- **Grain & Referential Integrity:** Composite grain `(game_key, date_key)` uniqueness and zero `NULL` / orphan foreign keys across all 4 dimensions.
- **Cross-Layer Metric Equality:** `SUM(avg_players) = 363,253,372.80` and `SUM(peak_players) = 730,296,071` match identically across Silver Parquet, Gold `fact_monthly_players`, Gold summary mart, Looker Studio CSVs, and **live AWS S3 Gold Parquet** queried directly via DuckDB `httpfs`.
- **Idempotency:** Repeated Gold builds produce identical row counts and metric totals.

All **11 automated `pytest` checks** in [`tests/test_pipeline.py`](tests/test_pipeline.py) pass end-to-end (full local pipeline runtime: **~8.4 seconds**).

---

## 10. Project Structure

```text
steam-engagement-bi/
├── src/
│   └── pipeline/
│       ├── config.py                  # Portable relative path configuration
│       ├── ingest_bronze.py           # Immutable raw ingestion + SHA-256 manifest
│       ├── profile_sources.py         # Automated source profiling & join coverage check
│       ├── build_silver.py            # Validation, Quarantine, Silver Parquet & DQ Report
│       ├── build_gold.py              # DuckDB Gold Star Schema & reconciliation audit
│       ├── export_looker_studio.py    # 5 reconciled Gold CSV marts for Looker Studio
│       ├── sync_s3.py                 # Idempotent AWS S3 sync + DuckDB s3:// verification
│       └── run.py                     # Single-command CLI entrypoint
├── notebooks/
│   └── Steam_BI_Portfolio_Pipeline.ipynb  # Top-to-bottom executed portfolio notebook
├── tests/
│   └── test_pipeline.py               # 11 automated quality, star-schema & S3 tests
├── dashboard/
│   ├── looker_studio/                 # 5 Gold CSV marts + Looker Studio build guide
│   ├── previews/                      # 4 Gold-backed verification charts (PNG)
│   ├── dax_measures.dax               # Power BI DAX semantic layer
│   ├── powerbi_guide.md               # Alternative Power BI Desktop build guide
│   ├── generate_audit_charts.py       # Reproducible Gold chart & KPI benchmark script
│   └── kpi_benchmarks.json            # Exact Gold KPI reconciliation targets
├── data/
│   ├── .gitignore                     # Excludes raw/large data; tracks audit manifests
│   ├── bronze/manifest.json           # SHA-256 provenance manifest
│   └── gold/data_quality_report.*     # Automated quality & reconciliation reports
├── docs/
│   ├── adr/                           # ADR-001, ADR-002, ADR-003
│   ├── evidence/                      # Live Looker Studio & AWS S3 screenshots
│   ├── business_question_and_kpis.md  # Heilmeier test, KPI tree & metric cards
│   ├── governance_risk_and_ai_log.md  # Premortem risk register, datasheet, GDPR & AI log
│   ├── portfolio_qa_and_pitch.md      # Conceptual Q&A & 4-minute pitch outline
│   └── source_profile.json            # Automated DuckDB Bronze profile output
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 11. Reproducing the Pipeline

### Prerequisites
- Python `3.11+` and Git
- Source datasets (`steamcharts.csv` and `games.csv`) placed in `data/bronze/` *(raw files are excluded from Git; SHA-256 baselines are recorded in `data/bronze/manifest.json`)*
- Optional: AWS IAM credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`, `S3_BUCKET`) in a local git-ignored `.env` file to run `--sync-s3` and `--verify-s3`

### Clone and Install Dependencies

```powershell
git clone https://github.com/kevluke/steam-engagement-bi.git
cd steam-engagement-bi
pip install -r requirements.txt
```

### Execute the End-to-End Pipeline

```powershell
# Local Medallion run (Bronze audit -> Profile -> Quarantine/Silver -> DuckDB Gold -> Looker CSVs)
python -m src.pipeline.run

# Full hybrid cloud run (adds idempotent AWS S3 sync + direct DuckDB s3:// Gold verification)
python -m src.pipeline.run --sync-s3 --verify-s3
```

### Run Automated Warehouse & Quality Tests

```powershell
python -m pytest -v
```

### Regenerate Verification Charts & KPI Benchmarks

```powershell
python dashboard/generate_audit_charts.py
```

---

## 12. Architecture Decisions & Governance Documentation

- **[ADR-001](docs/adr/0001-duckdb-parquet-medallion-stack.md):** Choosing Python + DuckDB + ZSTD Parquet over Apache Spark (`8.4s` runtime, `96× / 195×` compression).
- **[ADR-002](docs/adr/0002-validation-quarantine-and-left-join-policy.md):** Quarantine rules, non-destructive `gain = '-'` handling, RFC 4180 CSV escaping, and `LEFT JOIN` preservation of delisted titles.
- **[ADR-003](docs/adr/0003-aws-s3-cloud-lake-and-nosql-tradeoff.md):** AWS S3 Medallion cloud lake (`s3://steam-monthly-avg-players/`) and why operational MongoDB was intentionally omitted from the batch BI path.
- **[Business Question & KPI Cards](docs/business_question_and_kpis.md):** Heilmeier evaluation, KPI driver tree, 4 formal KPI cards, and analytics maturity ladder.
- **[Governance, Risk Register & AI-Use Log](docs/governance_risk_and_ai_log.md):** Premortem risk register, Dataset Datasheet (survivorship bias & snapshot pricing caveats), GDPR zero-PII audit, and transparent AI-use log.
- **[Conceptual Portfolio Q&A & Pitch Guide](docs/portfolio_qa_and_pitch.md):** Fact grain justification, Silver recovery workflow, Delta/Iceberg evaluation, and 4-minute presentation outline.
