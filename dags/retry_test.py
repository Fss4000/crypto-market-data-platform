from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator


def fail_once(**context):
    ti = context["ti"]

    print(f"Current attempt: {ti.try_number}")

    if ti.try_number == 1:
        raise RuntimeError("Intentional failure for retry test")

    print("Retry succeeded!")


with DAG(
    dag_id="retry_mechanism_test",
    description="Test Airflow automatic retry",
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=pendulum.datetime(2026, 11, 19, tz="Asia/Seoul"),
    schedule=None,
    catchup=False,
    tags=["test"],
) as dag:

    retry_task = PythonOperator(
        task_id="fail_once_then_succeed",
        python_callable=fail_once,
    )