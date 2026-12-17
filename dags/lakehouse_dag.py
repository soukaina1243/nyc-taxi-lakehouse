from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"

default_args = {"retries": 2, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="nyc_taxi_lakehouse",
    description="Bronze -> Silver -> Gold sur NYC Yellow Taxi (backfill mensuel 2024)",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 12, 31),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "delta", "spark"],
) as dag:
    zones = BashOperator(task_id="load_zones", bash_command="python -m lakehouse.load_zones")
    bronze = BashOperator(task_id="ingest_bronze", bash_command=f"python -m lakehouse.ingest_bronze --month {MONTH}")
    silver = BashOperator(task_id="bronze_to_silver", bash_command=f"python -m lakehouse.bronze_to_silver --month {MONTH}")
    gold = BashOperator(task_id="silver_to_gold", bash_command=f"python -m lakehouse.silver_to_gold --month {MONTH}")

    zones >> bronze >> silver >> gold
