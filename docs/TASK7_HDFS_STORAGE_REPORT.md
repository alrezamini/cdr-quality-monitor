# Task 7 Deliverable: HDFS Storage Layout, Partitioning & Compression Report

- **Generated At:** `2026-12-07 09:00:16 UTC`
- **Dataset Profile:** `dev` (`10,000` enriched CDR records)
- **HDFS Target Root:** `hdfs://namenode:8020/data/lab_benchmarks/dev`
- **Test Predicate for Partition Pruning (Q1):** `event_date = '2026-01-01' AND region_id = 'R3'`

## 1. Executive Summary & Architectural Decision

Across **10,000** CDR records stored on HDFS, migrating from raw uncompressed JSONL (`3.59 MB`) to **Parquet with Snappy/Zstd compression and composite partitioning (`event_date`, `region_id`)** significantly reduces HDFS storage footprint while accelerating analytical queries through **Partition Pruning** and **Columnar Projection**.

- **Lowest Storage Footprint:** `Parquet Flat (Snappy)` at **227.92 KB** (**93.8%** space reduction vs. JSONL baseline, `16.12x` compression ratio).
- **Fastest Partition-Pruned Query (Q1):** `Parquet Partitioned [date, region] (Gzip)` at **85.19 ms**.
- **Recommended Production Layout:** `Parquet + Snappy (or Zstd) partitioned by (event_date, region_id)` — balances low CPU decompression overhead for real-time Spark streaming appends with rapid regional/daily dashboard queries.

## 2. HDFS Storage Footprint & Write Performance Comparison

| ID | Storage Layout & Codec | Partition Keys | HDFS Size | Files | Compression Ratio | Space Saved | Write Time (ms) |
|---|---|---|---|---|---|---|---|
| S1 | JSONL (Uncompressed Baseline) | `None (Flat)` | **3.59 MB** | 3 | 1.0x | 0.0% | 562.88 |
| S2 | Parquet Flat (Uncompressed) | `None (Flat)` | **465.12 KB** | 3 | 7.9x | 87.3% | 1243.25 |
| S3 | Parquet Flat (Snappy) | `None (Flat)` | **227.92 KB** | 3 | 16.12x | 93.8% | 344.89 |
| S4 | Parquet Partitioned [date] (Snappy) | `event_date` | **238.69 KB** | 4 | 15.39x | 93.5% | 723.15 |
| S5 | Parquet Partitioned [date, region] (Snappy) | `event_date, region_id` | **336.36 KB** | 16 | 10.92x | 90.8% | 2073.98 |
| S6 | Parquet Partitioned [date, region] (Gzip) | `event_date, region_id` | **256.05 KB** | 16 | 14.35x | 93.0% | 3669.24 |
| S7 | Parquet Partitioned [date, region] (Zstd) | `event_date, region_id` | **243.42 KB** | 16 | 15.09x | 93.4% | 3655.08 |

## 3. Analytical Query Latency Benchmark (Average of 3 Runs)

- **Q1 (Partition Pruning):** Filter by specific `event_date` and `region_id`, aggregate call count & duration by `outcome`.
- **Q2 (Full Columnar Scan):** Group all records by `region_id`, `technology`, and `outcome`.
- **Q3 (Predicate Pushdown):** Filter non-completed calls (`outcome != 'COMPLETED'`) and count per `cell_id`.

| ID | Storage Layout & Codec | Q1: Pruned Filter (ms) | Q2: Full Aggregation (ms) | Q3: Drop-Call Scan (ms) |
|---|---|---|---|---|
| S1 | JSONL (Uncompressed Baseline) | **233.24** | 194.22 | 202.24 |
| S2 | Parquet Flat (Uncompressed) | **143.41** | 118.95 | 116.08 |
| S3 | Parquet Flat (Snappy) | **127.75** | 105.54 | 107.68 |
| S4 | Parquet Partitioned [date] (Snappy) | **112.05** | 112.93 | 118.76 |
| S5 | Parquet Partitioned [date, region] (Snappy) | **90.51** | 165.69 | 180.46 |
| S6 | Parquet Partitioned [date, region] (Gzip) | **85.19** | 136.25 | 134.23 |
| S7 | Parquet Partitioned [date, region] (Zstd) | **88.05** | 119.41 | 152.29 |

## 4. Engineering Trade-offs & Small-File Mitigation

1. **Why `(event_date, region_id)`?** Telecom quality dashboards slice metrics primarily by time window/day and geographic region. Low-cardinality partition keys (`region_id` has ~4-10 regions) prevent directory explosion on the HDFS NameNode.
2. **Why NOT partition by `cell_id` or `subscriber_id`?** High-cardinality keys create thousands of tiny Parquet files (< 1 MB vs. HDFS 128 MB block size), exhausting NameNode heap memory and degrading Spark task scheduling.
3. **Snappy vs. Zstd vs. Gzip:** `Snappy` offers the lowest CPU overhead for continuous streaming micro-batches, whereas `Zstd` provides near-Gzip compression ratios at much faster decompression speeds for cold/curated historical tiers.
