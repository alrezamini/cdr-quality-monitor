"""End-to-end test of the CDR pipeline, and periodic evidence snapshots.

Every task runs one step of orchestration/steps.sh. Results: reports/evidence/<run-id>/summary.md
"""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

STEPS = f"bash {os.environ['CDR_PROJECT_DIR']}/orchestration/steps.sh"

with DAG(
    dag_id="cdr_e2e",
    description="Replay, faults, resend, reconcile and late record, with evidence",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "dataset": Param("dev", enum=["dev", "standard"], description="begin deletes the ClickHouse data of this profile"),
        "rate": Param(None, type=["null", "integer"], minimum=1,
                      description="records/s. Empty: 20 for dev (9 min), 100 for standard (2.8 h)"),
    },
) as e2e:

    def step(name, hours=1, **kwargs):
        return BashOperator(
            task_id=name,
            bash_command=f"{STEPS} {name}",
            env={"E2E_DATASET": "{{ params.dataset }}", "E2E_RATE": "{{ params.rate or '' }}"},
            append_env=True,
            execution_timeout=timedelta(hours=hours),
            **kwargs,
        )

    begin = step("begin")
    # A retry of produce continues from the producer checkpoint.
    produce = step("produce", hours=8, retries=2, retry_delay=timedelta(seconds=30))
    faults = step("faults", hours=8)
    # all_done: a failed check must not stop the later checks. Steps exit at once if begin failed.
    after = [step(name, hours=2, trigger_rule="all_done")
             for name in ("stream_check", "resend", "reconcile", "late", "summary")]

    begin >> [produce, faults] >> after[0]
    for previous, following in zip(after, after[1:]):
        previous >> following

with DAG(
    dag_id="cdr_snapshot",
    description="Evidence every 15 minutes while cdr_e2e is running; skipped otherwise",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
) as snapshots:
    BashOperator(
        task_id="snapshot",
        bash_command=f"{STEPS} snapshot periodic",
        skip_on_exit_code=99,
        execution_timeout=timedelta(minutes=10),
    )
