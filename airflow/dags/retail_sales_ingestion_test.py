from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)


# --------------------------------------------------
# GCP Configuration
# --------------------------------------------------

PROJECT_ID = "retail-sales-de-srihitha"
GCS_BUCKET = "retail-sales-de-srihitha13-raw"
GCS_PREFIX = "raw/2026-11-20/"

BQ_DATASET = "raw_staging"
BQ_LOCATION = "asia-south1"
GCP_CONN_ID = "google_cloud_default"


# --------------------------------------------------
# Source Files, Schemas and Expected Row Counts
# --------------------------------------------------

TABLE_CONFIGS = {
    "customers": {
        "filename": "olist_customers_dataset.csv",
        "table": "olist_customers_airflow_test",
        "expected_rows": 99441,
        "schema": [
            ("customer_id", "STRING"),
            ("customer_unique_id", "STRING"),
            ("customer_zip_code_prefix", "INTEGER"),
            ("customer_city", "STRING"),
            ("customer_state", "STRING"),
        ],
    },

    "orders": {
        "filename": "olist_orders_dataset.csv",
        "table": "olist_orders_airflow_test",
        "expected_rows": 99441,
        "schema": [
            ("order_id", "STRING"),
            ("customer_id", "STRING"),
            ("order_status", "STRING"),
            ("order_purchase_timestamp", "TIMESTAMP"),
            ("order_approved_at", "TIMESTAMP"),
            ("order_delivered_carrier_date", "TIMESTAMP"),
            ("order_delivered_customer_date", "TIMESTAMP"),
            ("order_estimated_delivery_date", "TIMESTAMP"),
        ],
    },

    "order_items": {
        "filename": "olist_order_items_dataset.csv",
        "table": "olist_order_items_airflow_test",
        "expected_rows": 112650,
        "schema": [
            ("order_id", "STRING"),
            ("order_item_id", "INTEGER"),
            ("product_id", "STRING"),
            ("seller_id", "STRING"),
            ("shipping_limit_date", "TIMESTAMP"),
            ("price", "FLOAT"),
            ("freight_value", "FLOAT"),
        ],
    },

    "products": {
        "filename": "olist_products_dataset.csv",
        "table": "olist_products_airflow_test",
        "expected_rows": 32951,
        "schema": [
            ("product_id", "STRING"),
            ("product_category_name", "STRING"),
            ("product_name_lenght", "INTEGER"),
            ("product_description_lenght", "INTEGER"),
            ("product_photos_qty", "INTEGER"),
            ("product_weight_g", "INTEGER"),
            ("product_length_cm", "INTEGER"),
            ("product_height_cm", "INTEGER"),
            ("product_width_cm", "INTEGER"),
        ],
    },
}


# --------------------------------------------------
# Default Arguments
# --------------------------------------------------

default_args = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


# --------------------------------------------------
# Define DAG
# --------------------------------------------------

with DAG(
    dag_id="retail_sales_ingestion_test",
    description="Parallel GCS to BigQuery ingestion with row-count validation",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["retail_sales", "gcs", "bigquery", "ingestion"],
) as dag:

    for name, config in TABLE_CONFIGS.items():

        destination = (
            f"{PROJECT_ID}.{BQ_DATASET}.{config['table']}"
        )

        schema_fields = [
            {
                "name": column_name,
                "type": column_type,
                "mode": "NULLABLE",
            }
            for column_name, column_type in config["schema"]
        ]

        # ------------------------------------------
        # Load CSV from GCS into BigQuery
        # ------------------------------------------

        load_task = GCSToBigQueryOperator(
            task_id=f"load_{name}_test",

            bucket=GCS_BUCKET,

            source_objects=[
                GCS_PREFIX + config["filename"]
            ],

            destination_project_dataset_table=destination,

            source_format="CSV",

            skip_leading_rows=1,

            schema_fields=schema_fields,

            create_disposition="CREATE_IF_NEEDED",

            write_disposition="WRITE_TRUNCATE",

            field_delimiter=",",

            quote_character='"',

            allow_quoted_newlines=True,

            autodetect=False,

            gcp_conn_id=GCP_CONN_ID,

            location=BQ_LOCATION,
        )

        # ------------------------------------------
        # Validate Loaded Row Count
        # ------------------------------------------

        validate_task = BigQueryInsertJobOperator(
            task_id=f"validate_{name}_count",

            configuration={
                "query": {
                    "query": f"""
                        ASSERT (
                            SELECT COUNT(*) = {config['expected_rows']}
                            FROM `{destination}`
                        ) AS '{name} row count mismatch';
                    """,
                    "useLegacySql": False,
                }
            },

            gcp_conn_id=GCP_CONN_ID,

            location=BQ_LOCATION,

            retries=0,
        )

        # ------------------------------------------
        # Task Dependency
        # ------------------------------------------

        load_task >> validate_task
