from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from pendulum import datetime
import os
from airflow.models import Variable


def get_setting(name: str, default: str) -> str:
    """Read config from Airflow Variable first, then environment, then default."""
    return Variable.get(name, default_var=os.environ.get(name.upper(), default))


ENV = get_setting("banking_env", "dev")
PROJECT_ID = get_setting("banking_project_id", "dev-banking-515311")
REGION = get_setting("banking_region", "us-east1")
BQ_LOCATION = get_setting("banking_bq_location", "US")
TEMP_BUCKET = get_setting("banking_temp_bucket", "banking-temp-dev-bkt")
RUNTIME_SERVICE_ACCOUNT = get_setting("banking_runtime_service_account", "")

TEMP_LOCATION = f"gs://{TEMP_BUCKET}/temp/"
STAGING_LOCATION = f"gs://{TEMP_BUCKET}/staging/"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": int(get_setting("banking_default_retries", "2")),
    "retry_delay": timedelta(minutes=int(get_setting("banking_retry_delay_minutes", "5"))),
    "email_on_failure": False,
}


with DAG(
    dag_id="banking_master_dag",
    description="Master DAG orchestrating Banking Data Platform",
    start_date=datetime(2026, 1, 1, tz="UTC"),
    schedule="@once",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "master", "orchestration"],
) as dag:
    start = EmptyOperator(task_id="start")

    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion_dag",
        trigger_dag_id="banking_ingestion_dag",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(minutes=30),
        allowed_states=["success"],
        failed_states=["failed"],
    )

    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze_dag",
        trigger_dag_id="banking_bronze_dag",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=2),
        allowed_states=["success"],
        failed_states=["failed"],
    )

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver_dag",
        trigger_dag_id="banking_silver_dag",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=1),
        allowed_states=["success"],
        failed_states=["failed"],
    )

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_dag",
        trigger_dag_id="banking_gold_dag",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=1),
        allowed_states=["success"],
        failed_states=["failed"],
    )

    end = EmptyOperator(task_id="end")

    start >> trigger_ingestion >> trigger_bronze >> trigger_silver >> trigger_gold >> end
