# Orchestration and evidence

Airflow runs the full end-to-end test without supervision and saves evidence for the report.
All logic is in `steps.sh`; the DAG `cdr_e2e` only calls its steps. `cdr_snapshot` adds evidence every 15 minutes.

| Step | What it proves |
|---|---|
| `begin` | Clean start: new topic, empty table. **Deletes the ClickHouse data of the selected profile.** |
| `produce` + `faults` | Spark `kill -9`, 90 s ClickHouse outage and a producer kill, all while data is arriving |
| `stream_check` | Lag is zero and the stream totals are exact |
| `resend` | The whole file is sent again and nothing is counted twice |
| `reconcile` | Every row equals the independent batch reference; both injected alerts are found |
| `late` | One late record adds exactly one call; a record from 2099 goes to quarantine |
| `summary` | `summary.md`; the run fails if any check failed |

## Run

Needs Kafka running, `output-sink/demo/.env.demo`, `output-sink/.env.clickhouse.<dataset>`, and the images
`spark-cdr-runtime:4.2.1`, `cdr-quality-monitor-producer` and `cdr-api:0.1.0` already built. Run from the repository root:

```bash
docker compose -f orchestration/compose.yaml up -d --wait
docker exec cdr-airflow-airflow-1 /entrypoint airflow dags trigger cdr_e2e --conf '{"dataset": "standard"}'
```

`bash orchestration/night.sh` does an unattended server run: dev first, then standard only if dev passed.

UI: `http://127.0.0.1:18088` (through an SSH tunnel), user `admin`. The password is generated on the first start:

```bash
docker exec cdr-airflow-airflow-1 cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

The same steps work without Airflow: `E2E_DATASET=dev bash orchestration/steps.sh begin`, then the next steps.

## Evidence

`reports/evidence/<run-id>/`: `summary.md`, `results.tsv`, `timeline.csv` (offsets, totals, Spark CPU and memory),
`logs/`, and `snapshots/<time>-<label>/` with `dashboard.png`, the API responses and the container status.
