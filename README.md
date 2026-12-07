# Telecom CDR pipeline

Data flow: **Producer → Kafka → Spark → HDFS → Dashboard**

## 1. Team contract

All shared values are in the `.env` file. Change a value only after the team agrees.

| Item | Value | Owner |
|---|---|---|
| Kafka address (inside Docker) | `kafka:9092` | Producer colleague |
| Kafka address (from your computer) | `localhost:29092` | Producer colleague |
| Kafka topic | `cdr-events` (3 partitions) | Producer colleague |
| HDFS address | `hdfs://namenode:8020` | Hadoop colleague |
| HDFS folders | `/data/raw`, `/data/curated` | Hadoop colleague |
| Spark master | `spark://spark-master:7077` | Spark colleague |
| Spark Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.3` | Spark colleague |
| Dashboard port | `8050`, must answer `GET /health` | Dashboard colleague |
| docker-compose and CI/CD | this repository | DevOps |

**CAUTION:** Keep Spark and the Spark Kafka connector on the same version (3.5.3).

## 2. Folders

| Folder | Content | Owner |
|---|---|---|
| `producer/` | Placeholder producer. Replace `app.py`. | Producer colleague |
| `dashboard/` | Placeholder dashboard. Replace `app.py`. | Dashboard colleague |
| `spark/jobs/` | Spark jobs. `smoke_job.py` is for the CI test. | Spark colleague |
| `config/hadoop.env` | HDFS settings | Hadoop colleague |
| `data/dev/` | Dev dataset (10,000 records) | All |
| `scripts/smoke_test.sh` | Test of the full stack | DevOps |
| `.github/workflows/ci.yml` | CI/CD pipeline | DevOps |

## 3. Start the stack

Requirements: Docker with Compose v2 and at least 6 GB of free memory.

```bash
docker compose up -d --build
bash scripts/smoke_test.sh
```

Web pages:

- HDFS NameNode: http://localhost:9870
- Spark master: http://localhost:8080
- Dashboard: http://localhost:8050

**NOTE:** The data in Kafka and HDFS is not kept after `docker compose down`.
Run the producer again to load the data.

Stop the stack and delete all data:

```bash
docker compose down -v
```

## 4. Run a Spark job

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-jobs/YOUR_JOB.py
```

Inside the job, read the addresses from the environment variables
`KAFKA_BOOTSTRAP`, `KAFKA_TOPIC_CDR`, `HDFS_URL` and `HDFS_CURATED_DIR`.

## 5. Use the standard dataset

1. Put the standard files in `data/standard/`.
2. Set `DATASET=standard` in `.env`.

**CAUTION:** `dev` and `standard` are separate datasets. Never merge them.

## 6. Rules for colleagues

1. Do not write addresses or ports in your code. Use the environment variables.
2. Put your Python packages in a `requirements.txt` file in your folder.
3. Uncomment the `requirements.txt` lines in your `Dockerfile`.
4. Make sure that `scripts/smoke_test.sh` passes before you merge.
