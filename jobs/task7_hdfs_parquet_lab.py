"""
Task 7: HDFS Storage Layout, Partitioning & Compression Benchmark Lab
Evaluates JSONL vs Parquet (uncompressed, snappy, gzip, zstd) and partitioning strategies
(flat vs event_date vs event_date + region_id) on HDFS, measuring footprint and query latency.
"""
import os
import time
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_hdfs_stats(spark: SparkSession, hdfs_path: str):
    """Uses Hadoop FileSystem API via Py4J to get exact byte size and file count on HDFS."""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(hdfs_path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    path = jvm.org.apache.hadoop.fs.Path(hdfs_path)
    if not fs.exists(path):
        return 0, 0
    summary = fs.getContentSummary(path)
    return int(summary.getLength()), int(summary.getFileCount())


def format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    elif num_bytes < 1024 ** 2:
        return f"{num_bytes / 1024:.2f} KB"
    elif num_bytes < 1024 ** 3:
        return f"{num_bytes / (1024 ** 2):.2f} MB"
    return f"{num_bytes / (1024 ** 3):.2f} GB"


def measure_query(spark: SparkSession, fmt: str, path: str, query_fn, runs: int = 3) -> float:
    """Runs a query multiple times (with 1 warmup) and returns average latency in ms."""
    df = spark.read.format(fmt).load(path)
    # Warmup
    query_fn(df).collect()
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        query_fn(df).collect()
        times.append((time.perf_counter() - t0) * 1000.0)
    return round(sum(times) / len(times), 2)


def main():
    hdfs_url = os.environ.get("HDFS_URL", "hdfs://namenode:8020")
    lab_dir = os.environ.get("HDFS_LAB_DIR", "/data/lab_benchmarks")
    dataset = os.environ.get("DATASET", "dev")
    cdr_file = os.environ.get("CDR_FILE", "/data/cdr.jsonl.gz")
    cell_file = os.environ.get("CELL_FILE", "/data/cell_inventory.csv")
    report_path = "/opt/lab-docs/TASK7_HDFS_STORAGE_REPORT.md"

    spark = (
        SparkSession.builder
        .appName(f"Task7-HDFS-Storage-Lab-{dataset}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Load & Enrich CDR dataset
    cdr_raw = spark.read.json(cdr_file)
    cells = spark.read.option("header", "true").option("inferSchema", "true").csv(cell_file)

    enriched_df = (
        cdr_raw
        .withColumn("event_ts", F.to_timestamp("start_ts"))
        .withColumn("end_event_ts", F.to_timestamp("end_ts"))
        .withColumn("duration_sec", F.unix_timestamp("end_event_ts") - F.unix_timestamp("event_ts"))
        .withColumn("event_date", F.to_date("event_ts"))
        .join(F.broadcast(cells), on="cell_id", how="left")
        .fillna({"region_id": "UNKNOWN", "technology": "UNKNOWN"})
        .cache()
    )

    total_records = enriched_df.count()
    sample_row = enriched_df.select("event_date", "region_id").where(F.col("event_date").isNotNull()).first()
    target_date = str(sample_row["event_date"]) if sample_row else "2026-01-01"
    target_region = str(sample_row["region_id"]) if sample_row else "R1"

    # Define storage scenarios
    scenarios = [
        {
            "id": "S1",
            "name": "JSONL (Uncompressed Baseline)",
            "format": "json",
            "compression": "none",
            "partitions": [],
            "subpath": "s1_jsonl_uncompressed",
        },
        {
            "id": "S2",
            "name": "Parquet Flat (Uncompressed)",
            "format": "parquet",
            "compression": "none",
            "partitions": [],
            "subpath": "s2_parquet_none_flat",
        },
        {
            "id": "S3",
            "name": "Parquet Flat (Snappy)",
            "format": "parquet",
            "compression": "snappy",
            "partitions": [],
            "subpath": "s3_parquet_snappy_flat",
        },
        {
            "id": "S4",
            "name": "Parquet Partitioned [date] (Snappy)",
            "format": "parquet",
            "compression": "snappy",
            "partitions": ["event_date"],
            "subpath": "s4_parquet_snappy_date",
        },
        {
            "id": "S5",
            "name": "Parquet Partitioned [date, region] (Snappy)",
            "format": "parquet",
            "compression": "snappy",
            "partitions": ["event_date", "region_id"],
            "subpath": "s5_parquet_snappy_date_region",
        },
        {
            "id": "S6",
            "name": "Parquet Partitioned [date, region] (Gzip)",
            "format": "parquet",
            "compression": "gzip",
            "partitions": ["event_date", "region_id"],
            "subpath": "s6_parquet_gzip_date_region",
        },
        {
            "id": "S7",
            "name": "Parquet Partitioned [date, region] (Zstd)",
            "format": "parquet",
            "compression": "zstd",
            "partitions": ["event_date", "region_id"],
            "subpath": "s7_parquet_zstd_date_region",
        },
    ]

    # Define 3 representative analytical queries
    # Q1: Point/Partition pruning by date + region
    q1_fn = lambda df: (
        df.filter((F.col("event_date") == target_date) & (F.col("region_id") == target_region))
        .groupBy("outcome")
        .agg(F.count("*").alias("cnt"), F.avg("duration_sec").alias("avg_dur"))
    )
    # Q2: Columnar projection + aggregation across all records
    q2_fn = lambda df: (
        df.groupBy("region_id", "technology", "outcome")
        .agg(F.count("*").alias("total_calls"), F.sum("duration_sec").alias("total_sec"))
    )
    # Q3: Quality drop-rate filter scan
    q3_fn = lambda df: (
        df.filter(F.col("outcome") != "COMPLETED")
        .groupBy("cell_id")
        .count()
    )

    results = []
    baseline_bytes = 1

    for sc in scenarios:
        target_uri = f"{hdfs_url}{lab_dir}/{dataset}/{sc['subpath']}"
        t_write_start = time.perf_counter()

        writer = (
            enriched_df.repartition(2)
            .write.mode("overwrite")
            .format(sc["format"])
            .option("compression", sc["compression"])
        )
        if sc["partitions"]:
            writer = writer.partitionBy(*sc["partitions"])
        writer.save(target_uri)

        write_ms = round((time.perf_counter() - t_write_start) * 1000.0, 2)
        size_bytes, file_count = get_hdfs_stats(spark, target_uri)
        if sc["id"] == "S1":
            baseline_bytes = max(size_bytes, 1)

        compression_ratio = round(baseline_bytes / max(size_bytes, 1), 2)
        space_saving_pct = round((1.0 - (size_bytes / baseline_bytes)) * 100.0, 1)

        q1_ms = measure_query(spark, sc["format"], target_uri, q1_fn)
        q2_ms = measure_query(spark, sc["format"], target_uri, q2_fn)
        q3_ms = measure_query(spark, sc["format"], target_uri, q3_fn)

        results.append({
            **sc,
            "write_ms": write_ms,
            "size_bytes": size_bytes,
            "size_human": format_bytes(size_bytes),
            "file_count": file_count,
            "ratio": compression_ratio,
            "saving_pct": space_saving_pct,
            "q1_ms": q1_ms,
            "q2_ms": q2_ms,
            "q3_ms": q3_ms,
        })
        print(f"[{sc['id']}] {sc['name']} -> Size: {format_bytes(size_bytes)} | Q1: {q1_ms}ms | Q2: {q2_ms}ms")

    # Generate Markdown Deliverable Report for Task 7
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    best_storage = min(results, key=lambda r: r["size_bytes"])
    best_query = min(results, key=lambda r: r["q1_ms"])

    md_lines = [
        "# Task 7 Deliverable: HDFS Storage Layout, Partitioning & Compression Report",
        "",
        f"- **Generated At:** `{now_str}`",
        f"- **Dataset Profile:** `{dataset}` (`{total_records:,}` enriched CDR records)",
        f"- **HDFS Target Root:** `{hdfs_url}{lab_dir}/{dataset}`",
        f"- **Test Predicate for Partition Pruning (Q1):** `event_date = '{target_date}' AND region_id = '{target_region}'`",
        "",
        "## 1. Executive Summary & Architectural Decision",
        "",
        f"Across **{total_records:,}** CDR records stored on HDFS, migrating from raw uncompressed JSONL (`{results[0]['size_human']}`) to **Parquet with Snappy/Zstd compression and composite partitioning (`event_date`, `region_id`)** significantly reduces HDFS storage footprint while accelerating analytical queries through **Partition Pruning** and **Columnar Projection**.",
        "",
        f"- **Lowest Storage Footprint:** `{best_storage['name']}` at **{best_storage['size_human']}** (**{best_storage['saving_pct']}%** space reduction vs. JSONL baseline, `{best_storage['ratio']}x` compression ratio).",
        f"- **Fastest Partition-Pruned Query (Q1):** `{best_query['name']}` at **{best_query['q1_ms']} ms**.",
        "- **Recommended Production Layout:** `Parquet + Snappy (or Zstd) partitioned by (event_date, region_id)` — balances low CPU decompression overhead for real-time Spark streaming appends with rapid regional/daily dashboard queries.",
        "",
        "## 2. HDFS Storage Footprint & Write Performance Comparison",
        "",
        "| ID | Storage Layout & Codec | Partition Keys | HDFS Size | Files | Compression Ratio | Space Saved | Write Time (ms) |",
        "|---|---|---|---|---|---|---|---|",
    ]

    for r in results:
        p_str = ", ".join(r["partitions"]) if r["partitions"] else "None (Flat)"
        md_lines.append(
            f"| {r['id']} | {r['name']} | `{p_str}` | **{r['size_human']}** | {r['file_count']} | {r['ratio']}x | {r['saving_pct']}% | {r['write_ms']} |"
        )

    md_lines.extend([
        "",
        "## 3. Analytical Query Latency Benchmark (Average of 3 Runs)",
        "",
        "- **Q1 (Partition Pruning):** Filter by specific `event_date` and `region_id`, aggregate call count & duration by `outcome`.",
        "- **Q2 (Full Columnar Scan):** Group all records by `region_id`, `technology`, and `outcome`.",
        "- **Q3 (Predicate Pushdown):** Filter non-completed calls (`outcome != 'COMPLETED'`) and count per `cell_id`.",
        "",
        "| ID | Storage Layout & Codec | Q1: Pruned Filter (ms) | Q2: Full Aggregation (ms) | Q3: Drop-Call Scan (ms) |",
        "|---|---|---|---|---|",
    ])

    for r in results:
        md_lines.append(
            f"| {r['id']} | {r['name']} | **{r['q1_ms']}** | {r['q2_ms']} | {r['q3_ms']} |"
        )

    md_lines.extend([
        "",
        "## 4. Engineering Trade-offs & Small-File Mitigation",
        "",
        "1. **Why `(event_date, region_id)`?** Telecom quality dashboards slice metrics primarily by time window/day and geographic region. Low-cardinality partition keys (`region_id` has ~4-10 regions) prevent directory explosion on the HDFS NameNode.",
        "2. **Why NOT partition by `cell_id` or `subscriber_id`?** High-cardinality keys create thousands of tiny Parquet files (< 1 MB vs. HDFS 128 MB block size), exhausting NameNode heap memory and degrading Spark task scheduling.",
        "3. **Snappy vs. Zstd vs. Gzip:** `Snappy` offers the lowest CPU overhead for continuous streaming micro-batches, whereas `Zstd` provides near-Gzip compression ratios at much faster decompression speeds for cold/curated historical tiers.",
    ])

    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(md_lines) + "\n")

    print(f"SUCCESS: Task 7 report written to {report_path}")
    spark.stop()


if __name__ == "__main__":
    main()
