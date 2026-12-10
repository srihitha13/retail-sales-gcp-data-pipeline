from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from retail_sales_end_to_end import send_failure_alert


def simulate_failure():
    raise ValueError(
        "Simulated Retail Sales failure for alert integration testing"
    )


with DAG(
    dag_id="retail_sales_alert_integration_test",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["retail_sales", "alerts", "testing"],
) as dag:

    test_failure = PythonOperator(
        task_id="simulate_failure",
        python_callable=simulate_failure,
        on_failure_callback=send_failure_alert,
        retries=0,
    )
