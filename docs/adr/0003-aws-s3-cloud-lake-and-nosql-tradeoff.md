# ADR 0003: Host Medallion Lake on AWS S3 (`s3://steam-monthly-avg-players/`) and Exclude Operational NoSQL (MongoDB) from the Batch BI Path

## Status
Accepted (2026-12-16)

## Context
To satisfy cloud-native storage and separation of storage from compute (Day 5–6: Cloud Data Platforms & NoSQL), we need a durable cloud storage layer for our Medallion datasets (`bronze/`, `quarantine/`, `silver/`, `gold/`). We also evaluated whether to introduce a NoSQL document database (**MongoDB Atlas**) alongside object storage to hold the semi-structured Steam Games catalog (`games.csv` / `games.json`).

## Options Considered
1. **AWS S3 Cloud Data Lake (`s3://steam-monthly-avg-players/`) only — Medallion Object Storage** *(Selected)*
   - *Pros:* True separation of storage and compute; virtually unlimited object storage with default **SSE-S3 encryption at rest** and **Block Public Access** enabled; handles both raw CSV snapshots (`546 MB` in `bronze/`) and compressed columnar Parquet (`11.2 MB` Silver, `6.4 MB` Gold) seamlessly; directly queryable by DuckDB (`httpfs`/`s3://`), Spark, Athena, or Databricks without vendor lock-in.
   - *Cons:* Object storage does not serve millisecond point-lookups for an operational web application.
2. **AWS S3 + MongoDB Atlas (Free M0, 512 MB cap)**
   - *Pros:* MongoDB excels as an operational document store for variable nested schemas (`genres[]`, `tags[]`, `screenshots[]`, `ai_disclosure`).
   - *Cons:* Our workload is **100% batch analytical BI** (aggregating 611K monthly rows across 13 years), not a live operational storefront. As emphasized in Day 5–6 (Round A5 & G1), BI dashboards must never query operational NoSQL databases directly. In addition, raw `games.csv` (534 MB) and `games.json` (1.09 GB) both exceed MongoDB Atlas Free M0's 512 MB storage quota. Adding MongoDB without a live application adds operational complexity without analytical benefit (Day 4 §6.4: *"justified simple design over an unjustified complex one"*).

## Decision
1. **Cloud Lake on AWS S3:** Deploy all four Medallion prefixes to **`s3://steam-monthly-avg-players/`** with S3 Standard storage class, default SSE-S3 encryption, and Block Public Access enabled:
   - `s3://steam-monthly-avg-players/bronze/` — untouched raw snapshots (`games.csv`, `steamcharts.csv`, `manifest.json`, ~546 MB)
   - `s3://steam-monthly-avg-players/quarantine/` — rejected rows with `failed_rules` reasons (`*.parquet`, ~0.15 MB)
   - `s3://steam-monthly-avg-players/silver/` — typed, pruned, deduplicated ZSTD Parquet (`*.parquet`, ~11.2 MB)
   - `s3://steam-monthly-avg-players/gold/` — Star Schema Parquet tables + Data Quality & Reconciliation audit files (~6.4 MB)
2. **Intentionally Omit MongoDB from Batch BI:** Keep the analytical stack focused (**AWS S3 + DuckDB + Parquet + Looker Studio**).
3. **Clear Evolution Trigger:** If a publisher later launches a live web portal requiring low-latency document reads/writes on nested game metadata, introduce **MongoDB** strictly as the *operational store* and land periodic CDC/batch snapshots into `s3://steam-monthly-avg-players/bronze/` so BI continues reading exclusively from the analytical Gold layer.

## Consequences
- **Positive:** Clean separation of cloud storage and compute, zero free-tier quota failures, strong governance (private encrypted bucket), and a simple architecture directly aligned with Day 4–6 engineering principles.
- **Trade-off:** Manual/batch sync between local DuckDB runs and S3 until a CI/CD or scheduled Python `boto3` job is enabled in production.
