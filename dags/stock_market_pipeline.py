from datetime import datetime, timedelta
import os
import json
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException

from scripts.data_fetcher import fetch_and_store

DEFAULT_SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "AAPL,MSFT").split(",") if s.strip()]
ALPHA_API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
FETCH_SCHEDULE = os.getenv("AIRFLOW_SCHEDULE", "@daily")
EMAIL_ON_FAILURE = os.getenv("EMAIL_ON_FAILURE", "").split(",") if os.getenv("EMAIL_ON_FAILURE") else []


def api_health_check(**context):
    if not ALPHA_API_KEY:
        raise RuntimeError("ALPHA_VANTAGE_API_KEY not configured")


def fetch_task(**context):
    result = fetch_and_store(DEFAULT_SYMBOLS)
    # Backward-compatible: if legacy int returned
    if isinstance(result, int):
        context['ti'].xcom_push(key='rows_upserted', value=result)
        context['ti'].xcom_push(key='rate_limited', value=False)
    else:
        context['ti'].xcom_push(key='rows_upserted', value=result.get('total_rows', 0))
        context['ti'].xcom_push(key='rate_limited', value=result.get('rate_limited', False))


def data_quality_check(**context):
    # Simple DQ check: ensure we ingested at least 1 row, unless we were API rate-limited
    rows = context['ti'].xcom_pull(key='rows_upserted', task_ids='fetch_data')
    rate_limited = context['ti'].xcom_pull(key='rate_limited', task_ids='fetch_data') or False
    if (not rows or rows == 0) and rate_limited:
        # Skip instead of fail when API rate-limited to avoid noisy failures
        raise AirflowSkipException("Skipped DQ: upstream fetch hit API rate limits and ingested 0 rows.")
    if not rows or rows == 0:
        raise ValueError("Data quality failed: no rows ingested.")


def on_failure_callback(context):
    if not EMAIL_ON_FAILURE:
        return
    subject = f"Airflow DAG {context['dag'].dag_id} Failed"
    body = f"Task {context['task_instance'].task_id} failed.\nLog: {context['task_instance'].log_url}"
    try:
        send_email(EMAIL_ON_FAILURE, subject, body)
    except Exception:
        pass


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email": EMAIL_ON_FAILURE,
    "email_on_failure": bool(EMAIL_ON_FAILURE),
    "email_on_retry": False,
    "retries": int(os.getenv("AIRFLOW_TASK_RETRIES", "2")),
    "retry_delay": timedelta(minutes=int(os.getenv("AIRFLOW_RETRY_DELAY_MIN", "5"))),
}

with DAG(
    dag_id="stock_market_pipeline",
    schedule=FETCH_SCHEDULE,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=60),
    max_active_runs=1,
    tags=["stocks", "alpha_vantage"],
    on_failure_callback=on_failure_callback,
) as dag:

    start = EmptyOperator(task_id="start")

    api_check = PythonOperator(
        task_id="api_health_check",
        python_callable=api_health_check,
        retries=2,
        retry_delay=timedelta(minutes=2),
    )

    fetch = PythonOperator(
        task_id="fetch_data",
        python_callable=fetch_task,
        retries=3,
        retry_delay=timedelta(minutes=3),
        execution_timeout=timedelta(minutes=20),
    )

    dq = PythonOperator(
        task_id="data_quality_check",
        python_callable=data_quality_check,
        retries=0,
    )

    end = EmptyOperator(task_id="end")

    start >> api_check >> fetch >> dq >> end

