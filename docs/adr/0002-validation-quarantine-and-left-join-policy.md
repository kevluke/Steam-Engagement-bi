# ADR 0002: Validation, Quarantine, Null-Cleaning, and Delisted-Game `LEFT JOIN` Policy

## Status
Accepted (2026-12-16)

## Context
Profiling both raw Bronze datasets revealed four concrete data quality issues:
1. **Zero-activity / scrape-blackout months in `steamcharts.csv`:** 1,235 rows (0.20%) have `avg_players = 0` (including 1,140 where both `avg_players = 0` and `peak_players = 0`).
2. **Non-numeric `gain = '-'` in `steamcharts.csv`:** 6,728 rows (1.10%) store a literal dash `"-"` in `gain`—almost exactly one per tracked game (6,729 unique games), representing each game's initial tracking month with no prior month to compare against.
3. **Catalog anomalies in `games.csv`:** 8,145 non-commercial Steam Playtest entries, 9 novelty/spam price outliers above `$200` (up to `$999.99`), 3 nameless corrupt records, and 8,439 games with blank `Genres`.
4. **Unmatched join keys (5.50% of SteamCharts rows):** `steamcharts.steam_appid → games.AppID` achieved **94.49% row coverage / 94.74% key coverage**. The 354 unmatched `steam_appid`s (33,718 rows) are legacy or delisted Steam editions (e.g., *Grand Theft Auto III*, *Crysis*, *Mass Effect 2 (2010 Edition)*, *DOOM II*).
5. **RFC 4180 CSV Escaping Bug in `games.csv`:** Line 63,626 (AppID `551060`) contains a trailing backslash (`support\"`) inside `About the game`. DuckDB's auto-detector initially inferred `escape='\'`, breaking column alignment.

## Options Considered
1. **Silently filter bad rows and `INNER JOIN` SteamCharts to Games**
   - *Rejected:* Violates auditability (cannot tell how many rows vanished or why) and would silently erase 33,718 historical monthly player rows (5.50%) of iconic delisted games.
2. **Quarantine every imperfect row (including `gain = '-'` and missing `Genres`)**
   - *Rejected:* Dropping `gain = '-'` would delete every game's **Month-0 launch month**, destroying our post-launch retention analysis!
3. **Rule-based Quarantine + Non-Destructive Cleaning + `LEFT JOIN` with `-1` Unknown Members** *(Selected)*

## Decision
1. **Explicit CSV Parsing Contract:** Read `games.csv` with `quote='"', escape='"'` (strict RFC 4180 escaping) so embedded backslashes in game descriptions never shift columns.
2. **Quarantine With Reasons (`data/quarantine/*.parquet`):**
   - *SteamCharts:* Quarantine rows failing `valid_appid`, `valid_month`, `month_in_range`, `positive_avg_players`, `positive_peak_players`, `avg_le_peak`, or `name_present` (1,235 rows).
   - *Games Catalog:* Quarantine rows failing `valid_appid`, `name_present` (3 rows), `valid_price`, `plausible_price <= $200` (9 rows), `non_playtest_release` (8,145 rows — verified **0 overlap** with SteamCharts), `valid_release_date`, or `non_negative_reviews`.
   - Every quarantined row stores `failed_rules` (array) and `quarantine_reason` (string), and the pipeline asserts `bronze = quarantined + duplicates + silver`.
3. **Clean & Flag (Do Not Drop) Structural Nulls:**
   - Convert `gain = '-'` to `NULL` (`DOUBLE`) and set `is_initial_tracking_month = TRUE` (6,728 rows preserved).
   - Impute missing `Genres`, `Developers`, and `Publishers` to `'Unknown'` with explicit boolean flags (`has_missing_genre`, etc.).
4. **Preserve Delisted Games via `LEFT JOIN` + `-1` Unknown Members:**
   - Populate `dim_game` from all tracked `steam_appid`s in Silver SteamCharts, `LEFT JOIN`ing Silver Games. Matched games receive full store metadata (`catalog_status = 'Matched in Store Catalog'`); the 354 delisted titles retain their `steamcharts` game name with `catalog_status = 'Delisted / Unmatched'` and map to `genre_key = -1` and `price_tier_key = -1` (`Unknown / Delisted`).

## Consequences
- **Positive:** 100% Silver-to-Gold row and metric reconciliation (`611,030` rows, zero silent drops); Power BI users can filter `Matched in Store Catalog` vs. `Delisted / Unmatched` transparently; Month-0 launch retention data stays intact.
- **Negative / Trade-off:** `dim_genre` and `dim_price_tier` include an `Unknown / Delisted` bar (~5.5% of rows) that must be explained to business stakeholders (addressed directly on Dashboard Page 3).
