# Governance Pack, Dataset Datasheet, Risk Register & AI-Use Log

---

## 1. Premortem Risk Register (Day 4 §6.5)

| Risk | Likelihood | Impact | Early Warning | Mitigation Implemented | Owner |
|---|---|---|---|---|---|
| **Unmatched join keys (delisted games)** | High | High | Coverage `< 95%` in Step 3 (`94.49%` row / `94.74%` key coverage) | `LEFT JOIN` to `dim_game` + `-1` (`Unknown / Delisted`) surrogate keys in `dim_genre` & `dim_price_tier`; explicit `catalog_status` slicer. | Data Engineer |
| **CSV quoting / escape corruption in `games.csv`** | High | High | DuckDB CSV parse error on line 63,626 (AppID `551060` trailing `\"`) | Enforced RFC 4180 parsing (`quote='"', escape='"'`) in both profiler and Silver ingestion; covered by `pytest`. | Data Engineer |
| **Semi-additive concurrency double-counting** | High | High | Annual total concurrent players jumping 12× in Power BI | Built DAX measure `Avg Monthly Concurrent Players` using `AVERAGEX(VALUES(dim_date[date_key]), ...)` rather than naive `SUM`. | BI Analyst |
| **Current price snapshot vs. historical launch price** | Medium | Medium | Legacy/delisted editions (e.g., *GTA V Legacy*) showing `$0` price today | Documented in Datasheet & Dashboard footer; added `initial_price_usd` in `dim_game` and `catalog_status` filter. | Analytics Engineer |
| **Playtest / novelty price distortion** | Medium | Medium | 8,145 playtests and `$999.99` spam prices found during profiling | Quarantined with explicit `non_playtest_release` and `plausible_price` rules (`0` overlap with SteamCharts playtests). | Data Engineer |
| **Pipeline only runs on one laptop** | Medium | High | Hardcoded `C:\Users\...` paths failing on grader's machine | All paths resolved dynamically via `Path(__file__).resolve()` in `src/pipeline/config.py`; single entrypoint `python -m src.pipeline.run`. | Project Lead |

---

## 2. Dataset Datasheet Summary (Adapted from Gebru et al., Day 1 Task 7.3)

| Field | Source 1: SteamCharts (`steamcharts.csv`) | Source 2: Steam Games Catalog (`games.csv`) |
|---|---|---|
| **Motivation & Content** | Historical monthly concurrent player tracking scraped from public Steam Web API endpoints. | Public Steam Storefront catalog snapshot capturing pricing, genres, platforms, reviews, and AI disclosure flags. |
| **Volume & Grain** | 37.89 MB · 612,265 rows · 1 row per `(steam_appid, month)` across 6,729 games (`Jul 2012 – Sep 2025`). | 534.40 MB CSV (1,085 MB JSON) · 155,369 rows · 1 row per `AppID` (46 columns). |
| **Known Limitations & Biases** | **1. Survivorship / Tracking Coverage Bias:** SteamCharts tracks 6,729 prominent games (~4.3% of the 155K catalog), skewing toward commercially visible titles.<br>**2. Concurrency ≠ Unique MAU:** Concurrent players favor long-session multiplayer/live-service titles over short single-player games.<br>**3. Initial Tracking Month:** 6,728 rows have `gain = '-'` (cleaned to `NULL`). | **1. Point-in-Time Snapshot (SCD Type 1):** `Price` and `Positive/Negative` reviews reflect the late-2026 scrape rather than historical monthly values. Delisted legacy bundles (e.g., *GTA V Legacy*) can appear at `$0` when removed from standalone sale.<br>**2. Multi-Genre Simplification:** `dim_genre` models the primary listed genre (`split_part(Genres, ',', 1)`), preserving full `genres_raw` in `dim_game`. |
| **Privacy & GDPR Assessment** | **Zero personal data (no PII).** Contains strictly game-level aggregate counts and public catalog metadata; no user IDs, IP addresses, or individual player profiles. No re-identification risk under GDPR Art. 4(1). | **Zero personal data (no PII).** Developer/publisher names are commercial entities; support URLs/emails are pruned in Silver and excluded from Gold Parquet exports. |
| **Ethics & Governance Note** | `games.csv` includes Steam's `Uses AI` disclosure flag (`22,163` games = 14.3% of catalog). Exposed as a transparent boolean attribute in `dim_game` without discriminatory scoring. | Bronze files remain immutable (`manifest.json` SHA-256 checksums); raw data is excluded from Git via `data/.gitignore`. |

---

## 3. Transparent AI-Use Log (Required by Day 4 §6.8)

| Task / Layer | How AI Assistance Was Used | Independent Verification Performed |
|---|---|---|
| **Architecture & Scaffolding** | Structured the Medallion folder layout, DuckDB SQL patterns, and ADR templates aligned to `BST-CS4BD-08` lecture guidelines. | Verified relative path execution (`python -m src.pipeline.run`) and directory hygiene on local Windows environment. |
| **Profiling & Bug Discovery** | Built DuckDB profiling queries (`src/pipeline/profile_sources.py`) and caught RFC 4180 backslash-escape bug on `games.csv` line 63,626. | Verified exact row counts (`612,265` and `155,369`), join coverage (`94.49%`), and zero parse errors after enforcing `escape='"'`. |
| **Silver Quarantine & Gold SQL** | Implemented DuckDB 2.0-compatible list-comprehension validation rules, `LEFT JOIN` + `-1` unknown members, and reconciliation assertions. | Verified via `pytest -v` (**9/9 tests passing**) proving exact Bronze-to-Silver and Silver-to-Gold row & sum equality (`611,030` rows, `363,253,372.80` avg sum). |
| **Visual Audit & DAX** | Generated Python verification charts and Power BI DAX semantic layer (`DIVIDE(SUM, SUM)` and semi-additive `AVERAGEX`). | Visually inspected every generated PNG chart; caught and fixed matplotlib `$` math-text parsing, clipped titles, and cross-checked every documented metric against plotted Gold bars. |
