from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator


# --------------------------------------------------
# 1. Project Configuration
# --------------------------------------------------

PROJECT_ID = "retail-sales-de-srihitha"

GCP_CONN_ID = "google_cloud_default"

BQ_LOCATION = "asia-south1"

GCS_BUCKET = "retail-sales-de-srihitha13-raw"

GCS_PREFIX = "raw/2026-11-20/"

SQL_DIR = Path.home() / "retail-sales-gcp-data-pipeline/sql/gold"


# --------------------------------------------------
# 2. Read Existing SQL Files
# --------------------------------------------------

def read_sql(filename):
    return (SQL_DIR / filename).read_text()


# --------------------------------------------------
# 3. Validate GCS Source Files
# --------------------------------------------------

def check_source_files():

    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)

    expected_files = [
        "olist_customers_dataset.csv",
        "olist_orders_dataset.csv",
        "olist_order_items_dataset.csv",
        "olist_products_dataset.csv",
    ]

    for filename in expected_files:

        object_name = GCS_PREFIX + filename

        if not hook.exists(
            bucket_name=GCS_BUCKET,
            object_name=object_name
        ):
            raise FileNotFoundError(
                f"Missing GCS source file: {object_name}"
            )

        print(f"Verified: {object_name}")

    print("All four GCS source files verified successfully!")


# --------------------------------------------------
# 4. Default Arguments
# --------------------------------------------------

default_args = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


# --------------------------------------------------
# 5. Define Airflow DAG
# --------------------------------------------------

with DAG(
    dag_id="retail_sales_transformations",

    description="Retail Sales ETL with GCS validation, BigQuery transformations and data quality checks",

    start_date=datetime(2026, 12, 1),

    schedule=None,

    catchup=False,

    default_args=default_args,

    max_active_runs=1,

    tags=["retail_sales", "gcs", "bigquery", "data_quality"],

) as dag:

    # ----------------------------------------------
    # Task 1: Validate GCS Source Files
    # ----------------------------------------------

    check_gcs_files = PythonOperator(
        task_id="check_gcs_files",
        python_callable=check_source_files,
        retries=0,
    )

    # ----------------------------------------------
    # Task 2: Build Customer Dimension
    # ----------------------------------------------

    build_customer = BigQueryInsertJobOperator(
        task_id="build_dim_customer",

        configuration={
            "query": {
                "query": read_sql("create_dim_customer.sql"),
                "useLegacySql": False,
            }
        },

        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    # ----------------------------------------------
    # Task 3: Build Product Dimension
    # ----------------------------------------------

    build_product = BigQueryInsertJobOperator(
        task_id="build_dim_product",

        configuration={
            "query": {
                "query": read_sql("create_dim_product.sql"),
                "useLegacySql": False,
            }
        },

        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    # ----------------------------------------------
    # Task 4: Build Date Dimension
    # ----------------------------------------------

    build_date = BigQueryInsertJobOperator(
        task_id="build_dim_date",

        configuration={
            "query": {
                "query": read_sql("create_dim_date.sql"),
                "useLegacySql": False,
            }
        },

        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    # ----------------------------------------------
    # Task 5: Build Fact Sales
    # ----------------------------------------------

    build_fact = BigQueryInsertJobOperator(
        task_id="build_fact_sales",

        configuration={
            "query": {
                "query": read_sql("create_fact_sales.sql"),
                "useLegacySql": False,
            }
        },

        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    # ----------------------------------------------
    # Task 6: Validate Customer Keys
    # ----------------------------------------------

    validate_customer_keys = BigQueryInsertJobOperator(
        task_id="validate_customer_keys",

        configuration={
            "query": {
                "query": read_sql("validate_customer_keys.sql"),
                "useLegacySql": False,
            }
        },

        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
        retries=0,
    )

    # ----------------------------------------------
    # Task 7: Validate Gold Data
    # ----------------------------------------------

    validate_gold_data = BigQueryInsertJobOperator(
        task_id="validate_gold_data",

        configuration={
            "query": {
                "query": read_sql("validate_gold_data.sql"),
                "useLegacySql": False,
            }
        },

        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
        retries=0,
    )

    # ----------------------------------------------
    # 6. Define Task Dependencies
    # ----------------------------------------------

    check_gcs_files >> [
        build_customer,
        build_product,
        build_date
    ]

    [
        build_customer,
        build_product,
        build_date
    ] >> build_fact

    build_fact >> validate_customer_keys >> validate_gold_data
