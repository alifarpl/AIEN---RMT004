"""Airflow DAG: the single entry point for the omnichannel retail pipeline.

validate_raw >> initialize_schemas >> load_bronze >> build_silver
             >> quality_gate >> build_gold >> validate_gold_and_record

Every task gets the same pipeline_run_id: Airflow's own run_id for this DAG run.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

# Make the repo importable (pipelines/, shared/) no matter where Airflow runs from.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


@dag(
    dag_id="omnichannel_retail_pipeline",
    schedule=None,                 # run on demand from the UI or CLI
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,             # two runs at once would fight over the same tables
    default_args={"retries": 0},  # a failed check should stay failed, not retry
    tags=["milestone1"],
)
def omnichannel_retail_pipeline():
    # Imports live inside the tasks so the scheduler can parse this file quickly.

    @task
    def validate_raw(**context):
        from pipelines.common import start_run
        from pipelines.raw.validate_raw import validate_raw as run
        start_run(context["run_id"])
        run(context["run_id"])

    @task
    def initialize_schemas(**context):
        from pipelines.common import initialize_schemas as run
        run(context["run_id"])

    @task
    def load_bronze(**context):
        from pipelines.bronze.build_bronze import load_bronze as run
        run(context["run_id"])

    @task
    def build_silver(**context):
        from pipelines.silver.build_silver import build_silver as run
        run(context["run_id"])

    @task
    def quality_gate(**context):
        from pipelines.quality.quality_gate import quality_gate as run
        run(context["run_id"])  # raises on any failed check, so build_gold never starts

    @task
    def build_gold(**context):
        from pipelines.gold.build_gold import build_gold as run
        run(context["run_id"])

    @task
    def validate_gold_and_record(**context):
        from pipelines.gold.validate_gold import validate_gold_and_record as run
        run(context["run_id"])

    (validate_raw() >> initialize_schemas() >> load_bronze() >> build_silver()
     >> quality_gate() >> build_gold() >> validate_gold_and_record())


omnichannel_retail_pipeline()