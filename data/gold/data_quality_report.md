# Automated Data Quality & Reconciliation Report

Generated (UTC): `2026-12-16T20:39:53.095245+00:00`

## Reconciliation Proof
- **SteamCharts:** `1,235` quarantined + `0` duplicates + `611,030` silver = **`612,265`** bronze (0 unaccounted rows)
- **Games Catalog:** `8,157` quarantined + `0` duplicates + `147,212` silver = **`155,369`** bronze (0 unaccounted rows)

## Storage Compression Benchmark (Column Pruning + ZSTD Parquet)
- `steamcharts`: `37.89 MB` (Bronze CSV) -> `6.20 MB` (Silver Parquet)
- `games`: `534.40 MB` (Bronze CSV) -> `5.56 MB` (Silver Parquet)

## Rule-by-Rule Breakdown

| Dataset | Metric | Row Count | Dimension | % of Bronze |
|---|---|---:|---|---:|
| steamcharts | `rows_in_bronze` | 612,265 | Audit Total | 100.00% |
| steamcharts | `rows_quarantined` | 1,235 | Quarantined | 0.20% |
| steamcharts | `duplicates_removed` | 0 | Uniqueness | 0.00% |
| steamcharts | `rows_passed_silver` | 611,030 | Clean Output | 99.80% |
| steamcharts | `cleaned_dash_gain_to_null` | 6,439 | Flagged (Not Dropped) | 1.05% |
| steamcharts | `failed_rule:positive_avg_players` | 1,235 | Validity (Active Floor) | 0.20% |
| steamcharts | `failed_rule:positive_peak_players` | 1,140 | Validity (Active Floor) | 0.19% |
| games_catalog | `rows_in_bronze` | 155,369 | Audit Total | 100.00% |
| games_catalog | `rows_quarantined` | 8,157 | Quarantined | 5.25% |
| games_catalog | `duplicates_removed` | 0 | Uniqueness | 0.00% |
| games_catalog | `rows_passed_silver` | 147,212 | Clean Output | 94.75% |
| games_catalog | `flagged_missing_genre_imputed` | 305 | Flagged (Not Dropped) | 0.20% |
| games_catalog | `failed_rule:non_playtest_release` | 8,145 | Scope (Commercial Releases) | 5.24% |
| games_catalog | `failed_rule:plausible_price` | 9 | Accuracy (Outlier Cap <= $200) | 0.01% |
| games_catalog | `failed_rule:name_present` | 3 | Completeness | 0.00% |
