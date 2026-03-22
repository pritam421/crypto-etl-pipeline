from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import sys
import os

# Make scripts importable inside Airflow container
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

from extract import extract_crypto_data
from transform import transform_crypto_data
from load import load_data

# ─────────────────────────────────────────────
# Default DAG arguments
# ─────────────────────────────────────────────
default_args = {
    "owner":            "preetam",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

# ─────────────────────────────────────────────
# DAG Definition
# ─────────────────────────────────────────────
with DAG(
    dag_id="crypto_etl_pipeline",
    default_args=default_args,
    description="Daily ETL pipeline — CoinGecko API → PostgreSQL",
    schedule_interval="@daily",          # Runs every day at midnight UTC
    start_date=days_ago(1),
    catchup=False,
    tags=["etl", "crypto", "postgresql", "coingecko"],
) as dag:

    # ── Task 1: Extract ──────────────────────
    def run_extract(**context):
        """Pull raw data from CoinGecko API and push to XCom."""
        raw_data = extract_crypto_data()
        context["ti"].xcom_push(key="raw_data", value=raw_data)
        print(f"Extracted {len(raw_data)} records.")

    extract_task = PythonOperator(
        task_id="extract_crypto_data",
        python_callable=run_extract,
        provide_context=True,
    )

    # ── Task 2: Transform ────────────────────
    def run_transform(**context):
        """Pull raw data from XCom, transform, push clean data to XCom."""
        raw_data = context["ti"].xcom_pull(
            key="raw_data",
            task_ids="extract_crypto_data"
        )
        transformed = transform_crypto_data(raw_data)
        context["ti"].xcom_push(key="transformed_data", value=transformed)
        print(f"Transformed {len(transformed)} records.")

    transform_task = PythonOperator(
        task_id="transform_crypto_data",
        python_callable=run_transform,
        provide_context=True,
    )

    # ── Task 3: Load ─────────────────────────
    def run_load(**context):
        """Pull transformed data from XCom and load into PostgreSQL."""
        transformed_data = context["ti"].xcom_pull(
            key="transformed_data",
            task_ids="transform_crypto_data"
        )
        load_data(transformed_data)
        print(f"Loaded {len(transformed_data)} records into PostgreSQL.")

    load_task = PythonOperator(
        task_id="load_to_postgresql",
        python_callable=run_load,
        provide_context=True,
    )

    # ── Pipeline Flow ────────────────────────
    extract_task >> transform_task >> load_task
