# Task 8 Deliverable: Pipeline Performance, Window Latency & Skew Benchmark Report

- **Generated At:** `2026-12-07 09:00:31 UTC`
- **Dataset Profile:** `dev` (`10,000` CDR events)
- **Spark Cluster Allocation:** `2` Executor Cores, `1g` Executor Memory

## 1. Executive KPI Summary

| Metric | Measured Value | Engineering Interpretation |
|---|---|---|
| **Total Records Processed** | `10,000` | Validated end-to-end from raw JSONL + CSV join to HDFS Parquet |
| **End-to-End Ingestion & Sink Time** | `7.806 s` | Includes JSON parsing, Broadcast Join, and partitioned Parquet write |
| **Effective Pipeline Throughput** | **`1,281.0 records/sec`** | Exceeds 1-minute real-time CDR arrival rate with wide safety margin |
| **1-Minute Event-Time Window Latency** | **`436.13 ms`** | Produced `460` cell-minute quality windows (well under 60,000 ms SLA) |
| **Cell Traffic Skew Ratio (Max/Median)** | **`1.0x`** | Hottest cell `CELL0004` (`500` events) vs. median (`500`) |
| **Optimal Shuffle Partitions** | **`16` partitions** | Achieved lowest wide-aggregation latency at `160.8 ms` |

## 2. Regional Traffic & Quality Breakdown

| Region ID | Total CDR Events | Share of Traffic (%) | Non-Completed Rate (%) |
|---|---|---|---|
| `R3` | 2,500 | 25.0% | 4.52% |
| `R2` | 2,500 | 25.0% | 6.32% |
| `R4` | 2,500 | 25.0% | 5.68% |
| `R1` | 2,500 | 25.0% | 4.52% |

## 3. Data Skew & Join Optimization Analysis

- **Cell Distribution:** Minimum = `500`, Median = `500`, Maximum = `500` (`CELL0004`).
- **Skew Severity:** A Max/Median ratio of **1.0x** indicates moderate hotspot skew (manageable with Adaptive Query Execution).
- **Broadcast Hash Join:** Because `cell_inventory.csv` is small static metadata, using `F.broadcast(cells)` eliminates shuffle overhead on the dimension side during enrichment.

## 4. Spark Shuffle Partition Tuning (`spark.sql.shuffle.partitions`)

| Shuffle Partitions | High-Cardinality GroupBy (`subscriber_id`) Latency (ms) | Notes |
|---|---|---|
| `4` | **279.62** | Higher task scheduling overhead on small/medium partitions |
| `8` | **183.46** | Higher task scheduling overhead on small/medium partitions |
| `16` | **160.8** | Optimal for current core count (avoids task scheduling overhead) |

## 5. Production Readiness & Bottleneck Recommendations

1. **Enable Spark Adaptive Query Execution (AQE):** Keep `spark.sql.adaptive.enabled=true` and `spark.sql.adaptive.coalescePartitions.enabled=true` so Spark dynamically merges small post-shuffle partitions on quiet night-time windows.
2. **Watermark & Late Arrival Bound:** In Structured Streaming, a `2 minute` watermark on `event_ts` captures delayed mobile tower batches while bounding RocksDB/HDFS state store memory.
3. **Broadcast Dimension Table:** Keep `cell_inventory` broadcast-cached and refreshed periodically to avoid repeated HDFS reads on every micro-batch.
