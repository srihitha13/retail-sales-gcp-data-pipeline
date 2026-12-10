from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

from airflow.providers.standard.operators.python import (
    PythonOperator,
)

from airflow.providers.google.cloud.hooks.gcs import (
    GCSHook,
)
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)


# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

PROJECT_ID = "retail-sales-de-srihitha"

GCS_BUCKET = "retail-sales-de-srihitha13-raw"

GCS_PREFIX = "raw/2026-11-20/"

GCP_CONN_ID = "google_cloud_default"

BQ_LOCATION = "asia-south1"

STAGING_DATASET = "raw_staging"

GOLD_DATASET = "analytics_gold_airflow_test"

SQL_DIR = (
    Path.home()
    / "retail-sales-gcp-data-pipeline"
    / "sql"
    / "gold_airflow_test"
)


# ==================================================
# 2. SOURCE FILE CONFIGURATION
# ==================================================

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


# ==================================================
# 3. HELPER FUNCTIONS
# ==================================================

def read_sql(filename):

    sql_path = SQL_DIR / filename

    return sql_path.read_text()

# ==============================================
# EMAIL FAILURE ALERT CALLBACK
# ==============================================

def send_failure_alert(context):

    task_instance = context["task_instance"]

    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    run_id = context["run_id"]

    exception = context.get("exception")

    subject = f"Retail Sales Airflow Alert: {task_id} FAILED"

    message = f"""
    <h2>Retail Sales Pipeline Failure Alert</h2>

    <p><b>DAG:</b> {dag_id}</p>
    <p><b>Failed Task:</b> {task_id}</p>
    <p><b>Run ID:</b> {run_id}</p>
    <p><b>Status:</b> FAILED</p>
    <p><b>Error:</b> {exception}</p>

    <p>Please investigate the Airflow task logs.</p>
    """

    with SmtpHook(smtp_conn_id="smtp_default") as smtp:
        smtp.send_email_smtp(
            to="srihithalakkireddy@gmail.com",
            subject=subject,
            html_content=message,
        )


def check_source_files():

    hook = GCSHook(
        gcp_conn_id=GCP_CONN_ID
    )

    for config in TABLE_CONFIGS.values():

        object_name = (
            GCS_PREFIX + config["filename"]
        )

        if not hook.exists(
            bucket_name=GCS_BUCKET,
            object_name=object_name,
        ):

            raise FileNotFoundError(
                f"Missing GCS file: {object_name}"
            )

        print(f"Verified: {object_name}")

    print("All four GCS source files verified!")


# ==================================================
# 4. DEFAULT ARGUMENTS
# ==================================================

default_args = {

    "retries": 2,

    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": send_failure_alert,
}


# ==================================================
# 5. DEFINE DAG
# ==================================================

with DAG(

    dag_id="retail_sales_end_to_end",

    description=(
        "End-to-end Retail Sales ETL using "
        "GCS, BigQuery and Apache Airflow"
    ),

    start_date=datetime(2026, 12, 1),

    schedule=None,

    catchup=False,

    default_args=default_args,

    max_active_runs=1,

    tags=[
        "retail_sales",
        "gcs",
        "bigquery",
        "end_to_end",
        "data_quality",
    ],

) as dag:


    # ==============================================
    # TASK 1: CHECK GCS FILES
    # ==============================================

    check_gcs = PythonOperator(

        task_id="check_gcs_files",

        python_callable=check_source_files,

        retries=0,

    )


    # ==============================================
    # TASKS 2-9: STAGING INGESTION + VALIDATION
    # ==============================================

    staging_validation_tasks = []

    for name, config in TABLE_CONFIGS.items():

        destination = (
            f"{PROJECT_ID}."
            f"{STAGING_DATASET}."
            f"{config['table']}"
        )

        schema_fields = [

            {
                "name": column_name,
                "type": column_type,
                "mode": "NULLABLE",
            }

            for column_name, column_type
            in config["schema"]

        ]


        # Load CSV into BigQuery

        load_task = GCSToBigQueryOperator(

            task_id=f"load_{name}",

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


        # Validate staging row count

        validate_task = BigQueryInsertJobOperator(

            task_id=f"validate_{name}_staging",

            configuration={

                "query": {

                    "query": f"""

                        ASSERT (

                            SELECT COUNT(*) =
                                {config['expected_rows']}

                            FROM `{destination}`

                        ) AS '{name} staging count mismatch';

                    """,

                    "useLegacySql": False,

                }

            },

            gcp_conn_id=GCP_CONN_ID,

            location=BQ_LOCATION,

            retries=0,

        )


        check_gcs >> load_task >> validate_task

        staging_validation_tasks.append(
            validate_task
        )

    # ==============================================
    # VALIDATE STAGING REFERENTIAL INTEGRITY
    # ==============================================

    validate_staging_integrity = BigQueryInsertJobOperator(
        task_id="validate_staging_integrity",
        configuration={
            "query": {
                "query": read_sql("validate_staging_integrity.sql"),
                "useLegacySql": False,
            }
        },
        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
        retries=0,
    )

    # ==============================================
    # TASKS 10-12: BUILD GOLD DIMENSIONS
    # ==============================================

    build_customer = BigQueryInsertJobOperator(

        task_id="build_dim_customer",

        configuration={

            "query": {

                "query": read_sql(
                    "create_dim_customer.sql"
                ),

                "useLegacySql": False,

            }

        },

        gcp_conn_id=GCP_CONN_ID,

        location=BQ_LOCATION,

    )


    build_product = BigQueryInsertJobOperator(

        task_id="build_dim_product",

        configuration={

            "query": {

                "query": read_sql(
                    "create_dim_product.sql"
                ),

                "useLegacySql": False,

            }

        },

        gcp_conn_id=GCP_CONN_ID,

        location=BQ_LOCATION,

    )


    build_date = BigQueryInsertJobOperator(

        task_id="build_dim_date",

        configuration={

            "query": {

                "query": read_sql(
                    "create_dim_date.sql"
                ),

                "useLegacySql": False,

            }

        },

        gcp_conn_id=GCP_CONN_ID,

        location=BQ_LOCATION,

    )


    # ==============================================
    # TASK 13: BUILD FACT SALES
    # ==============================================

    build_fact = BigQueryInsertJobOperator(

        task_id="build_fact_sales",

        configuration={

            "query": {

                "query": read_sql(
                    "create_fact_sales.sql"
                ),

                "useLegacySql": False,

            }

        },

        gcp_conn_id=GCP_CONN_ID,

        location=BQ_LOCATION,

    )


    # ==============================================
    # TASK 14: VALIDATE GOLD TABLES
    # ==============================================

    validate_gold = BigQueryInsertJobOperator(

        task_id="validate_gold_data",

        configuration={

            "query": {

                "query": f"""

                    -- Customer keys must be unique
                    -- and non-NULL

                    ASSERT (

                        SELECT
                            COUNT(*) =
                            COUNT(DISTINCT customer_key)

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.dim_customer`

                    ) AS 'Invalid customer keys';


                    -- Product keys must be unique
                    -- and non-NULL

                    ASSERT (

                        SELECT
                            COUNT(*) =
                            COUNT(DISTINCT product_key)

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.dim_product`

                    ) AS 'Invalid product keys';


                    -- Date keys must be unique
                    -- and non-NULL

                    ASSERT (

                        SELECT
                            COUNT(*) =
                            COUNT(DISTINCT date_key)

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.dim_date`

                    ) AS 'Invalid date keys';


                    -- Fact table grain must be unique

                    ASSERT (

                        SELECT COUNT(*) = 0

                        FROM (

                            SELECT
                                order_id,
                                order_item_id

                            FROM
                            `{PROJECT_ID}.{GOLD_DATASET}.fact_sales`

                            GROUP BY
                                order_id,
                                order_item_id

                            HAVING COUNT(*) > 1

                        )

                    ) AS 'Duplicate order line items';


                    -- Foreign keys must not be NULL

                    ASSERT (

                        SELECT COUNT(*) = 0

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.fact_sales`

                        WHERE
                            customer_key IS NULL
                            OR product_key IS NULL
                            OR date_key IS NULL

                    ) AS 'NULL foreign keys detected';


                    -- Revenue must not be negative

                    ASSERT (

                        SELECT COUNT(*) = 0

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.fact_sales`

                        WHERE revenue < 0

                    ) AS 'Negative revenue detected';


                    -- Fact table row count

                    ASSERT (

                        SELECT COUNT(*) = 112650

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.fact_sales`

                    ) AS 'Fact sales row count mismatch';


                    -- Verify dimension references exist

                    ASSERT (

                        SELECT COUNT(*) = 0

                        FROM
                        `{PROJECT_ID}.{GOLD_DATASET}.fact_sales` f

                        LEFT JOIN
                        `{PROJECT_ID}.{GOLD_DATASET}.dim_customer` c
                        ON f.customer_key = c.customer_key

                        LEFT JOIN
                        `{PROJECT_ID}.{GOLD_DATASET}.dim_product` p
                        ON f.product_key = p.product_key

                        LEFT JOIN
                        `{PROJECT_ID}.{GOLD_DATASET}.dim_date` d
                        ON f.date_key = d.date_key

                        WHERE
                            c.customer_key IS NULL
                            OR p.product_key IS NULL
                            OR d.date_key IS NULL

                    ) AS 'Orphan foreign key detected';

                """,

                "useLegacySql": False,

            }

        },

        gcp_conn_id=GCP_CONN_ID,

        location=BQ_LOCATION,

        retries=0,

    )


    # ==============================================
    # 6. TASK DEPENDENCIES
    # ==============================================

    # All staging validations must succeed
    # before dimension transformations begin.
    for validation_task in staging_validation_tasks:
        validation_task >> validate_staging_integrity

    validate_staging_integrity >> [
        build_customer,
        build_product,
        build_date,
    ]

    # All dimensions must succeed before fact sales.

    [
        build_customer,
        build_product,
        build_date,
    ] >> build_fact


    # Final data quality validation

    build_fact >> validate_gold
