# ADR 0001: Choose Python + DuckDB + ZSTD Parquet Over Spark for the Medallion Pipeline

## Status
Accepted (2026-12-16)

## Context
Our portfolio project processes two real-world Steam datasets:
- `steamcharts.csv`: **37.89 MB**, 612,265 rows, 7 columns
- `games.csv`: **534.40 MB**, 155,369 rows, 46 columns (companion `games.json` in the same archive is **1,085.15 MB**)

Total raw CSV volume is **572.29 MB** (~1.12 GB if JSON is included). We must decide on the processing engine and storage format for the Bronze → Silver/Quarantine → Gold Medallion layers, keeping in mind both analytical performance and Power BI Desktop compatibility.

## Options Considered
1. **Apache Spark (PySpark local / Colab)** with Parquet
   - *Pros:* Demonstrates distributed DataFrame API; scales horizontally to multi-TB datasets.
   - *Cons:* Requires JVM startup (~10–20 s overhead per job), higher memory footprint on a single Windows laptop, Hadoop `winutils.exe` friction on Windows, and over-engineered for `< 1 GB` data (violates the Day 3 COST principle and Day 4 §6.4 *"Choose tools by data size, not by fashion"* rule).
2. **Pure pandas + CSV**
   - *Pros:* Familiar Python API.
   - *Cons:* Loading a 534 MB text-heavy CSV into pandas consumes multiple GB of RAM, runs slower for multi-way SQL joins/window functions, and CSV lacks columnar pruning, embedded schema types, and strong compression.
3. **Python orchestration + DuckDB SQL + ZSTD Parquet** *(Selected)*
   - *Pros:* In-process vectorized columnar SQL engine with zero JVM/cluster setup; native RFC 4180 CSV parser (`quote='"', escape='"'`); DuckDB SQL translates nearly 1:1 to Spark SQL / cloud warehouses; exports ZSTD-compressed Parquet files natively readable by Power BI Desktop.
   - *Cons:* Single-machine vertical scaling ceiling (though comfortably handles 50–100 GB datasets via out-of-core execution).

## Decision
We use **Python + DuckDB 2.x** as the transformation and modeling engine and **ZSTD-compressed Parquet** as the storage format for Silver, Quarantine, and Gold layers, backed by a persistent DuckDB warehouse (`data/steam_warehouse.duckdb`).

## Measured Consequences & Evidence
- **Speed:** Full Bronze → Quarantine/Silver → Gold Star Schema + reconciliation executes in **8.41 seconds** on a single machine (and 9 automated `pytest` tests complete in **4.59 seconds**).
- **Storage Compression (Column Pruning + Columnar ZSTD Parquet):**
  - `steamcharts`: `37.89 MB` CSV → **`6.20 MB`** Silver Parquet (**6.1× smaller**)
  - `games`: `534.40 MB` CSV (`1,085.15 MB` JSON) → **`5.56 MB`** Silver Parquet (**96.1× smaller than CSV**, **195× smaller than JSON**)
  - Complete Gold Star Schema (`fact_monthly_players` + 4 dimensions + audit tables): **`6.52 MB`** total, enabling sub-second Import Mode refreshes in Power BI Desktop.
- **Scale-Out Path:** Because all Silver and Gold transformations are pure SQL operating on Parquet files, migrating this exact SQL logic to **Spark SQL**, **Databricks**, or **BigQuery / Snowflake** if volume ever exceeds 100 GB requires minimal code changes.
