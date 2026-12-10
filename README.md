Retail Sales Batch ETL & Star Schema Warehouse
Project Overview
This project implements an end-to-end batch data engineering pipeline on Google Cloud using the Olist Brazilian E-Commerce dataset.

The pipeline ingests raw CSV files into Google Cloud Storage, loads them into BigQuery staging tables, transforms the data using SQL, builds an analytical Star Schema, and orchestrates the dimensional-model transformations using Google Cloud Workflows.

The project was built as a self-initiated data engineering portfolio project to demonstrate practical experience with:

Google Cloud Storage (GCS)
BigQuery
ANSI SQL
Dimensional Modeling
Star Schema
Data Profiling
Data Quality Validation
CTEs and Window Functions
Defensive Deduplication
NULL Handling
Google Cloud Workflows
Git and GitHub
Architecture
The data flows through the following layers:

Olist CSV Files
|
v
Google Cloud Storage
raw/YYYY-MM-DD/
|
v
BigQuery
raw_staging
|
v
SQL Transformations
|
v
analytics_gold
|
+---- dim_customer
+---- dim_product
+---- dim_date
+---- fact_sales
|
v
Analytical Queries
Star Schema
architecture/star_schema.png

The central fact table is fact_sales, which is connected to:

dim_customer
dim_product
dim_date
Fact table grain: One row per order line item.

Dataset
The project uses the Olist Brazilian E-Commerce dataset.

The following source files were used:

olist_customers_dataset.csv
olist_orders_dataset.csv
olist_order_items_dataset.csv
olist_products_dataset.csv
Raw CSV files are intentionally excluded from Git using .gitignore.

Source Data Profiling
Before loading the data into Google Cloud, the source CSV files were profiled locally using Python and pandas.

Dataset Rows Columns
Customers 99,441 5
Orders 99,441 8
Order Items 112,650 7
Products 32,951 9
The profiling process checked:

Column names
Data types
NULL values
Full-row duplicates
Business-key duplicates
Referential integrity
Business Key Validation
The following business keys were validated:

Customers: customer_id
Orders: order_id
Products: product_id
Order Items: (order_id, order_item_id)
No duplicate business keys were identified in the source data.

Referential-integrity checks also confirmed:

All orders had a matching customer
All order items had a matching order
All order items had a matching product
Google Cloud Storage Raw Layer
The source CSV files were uploaded to Google Cloud Storage using a date-based raw ingestion structure.

gs://retail-sales-de-srihitha13-raw/
└── raw/
└── 2026-11-20/
├── olist_customers_dataset.csv
├── olist_orders_dataset.csv
├── olist_order_items_dataset.csv
└── olist_products_dataset.csv
This preserves the original source files before transformation.

BigQuery Staging Layer
The raw files were loaded from Google Cloud Storage into the BigQuery raw_staging dataset.

raw_staging
├── olist_customers
├── olist_orders
├── olist_order_items
└── olist_products
Row counts were validated against the local source files after ingestion to ensure that records were not lost during the GCS-to-BigQuery load.

Data Transformations
SQL transformations were implemented using BigQuery Standard SQL.

The transformation logic includes:

Common Table Expressions (CTEs)
ROW_NUMBER() window functions
Defensive deduplication
SAFE_CAST
COALESCE
Surrogate-key generation
Dimensional modeling
Defensive Deduplication
Source profiling showed no duplicate business keys.

However, defensive deduplication was implemented using ROW_NUMBER() so that future source loads containing duplicate records can be handled consistently.

Example:

ROW_NUMBER() OVER (
PARTITION BY customer_id
ORDER BY customer_id
) AS row_num
Only row_num = 1 is retained.

NULL Handling
Data profiling identified several missing values.

For example, product_category_name contained 610 NULL values.

These were standardized using:

COALESCE(product_category_name, 'Unknown')
Missing product measurements such as weight, length, height, and width were preserved as NULL rather than converted to zero because an unknown measurement is not equivalent to a zero measurement.

Gold Star Schema
The final analytical model is stored in the BigQuery analytics_gold dataset.

dim_customer
Contains customer attributes including:

customer_key
customer_id
customer_unique_id
customer_zip_code_prefix
customer_city
customer_state
customer_key acts as the warehouse surrogate key.

dim_product
Contains product attributes including:

product_key
product_id
product_category_name
product_weight_g
product_length_cm
product_height_cm
product_width_cm
dim_date
The date dimension is derived from order_purchase_timestamp.

It contains:

date_key
full_date
day
month
month_name
quarter
year
day_of_week
The date_key follows the YYYYMMDD format.

fact_sales
The central fact table contains:

sales_key
order_id
order_item_id
customer_key
product_key
date_key
order_status
order_purchase_timestamp
quantity
item_price
freight_value
revenue
Fact Table Grain
The grain of fact_sales is:

One row per order line item

This grain was selected because one order can contain multiple products.

For this model:

quantity = 1
revenue = item_price
Freight is retained separately in freight_value.

Analytical Validation
The completed Star Schema was validated using analytical queries.

Use cases tested include:

Revenue by month
Revenue by product category
Revenue by customer state
Order counts
Item quantities
Example relationship:

fact_sales.date_key
|
v
dim_date.date_key
This allows revenue to be analyzed by year, quarter, month, and day.

Workflow Orchestration
Google Cloud Workflows is used to orchestrate the BigQuery transformation process.

The workflow executes the transformations sequentially:

START
|
v
build_dim_customer
|
v
build_dim_product
|
v
build_dim_date
|
v
build_fact_sales
|
v
FINISH
The workflow uses a dedicated service account with permissions required to submit BigQuery jobs and update the analytical tables.

A successful workflow execution rebuilds the complete Star Schema in dependency order.

Evidence
GCS Raw Layer
screenshots/gcs_raw_files.png

BigQuery Gold Tables
screenshots/bigquery_gold_tables.png

Analytical Validation
screenshots/bigquery_validation.png

Successful Workflow Execution
screenshots/workflow_execution_success.png

Repository Structure
retail-sales-gcp-data-pipeline/
│
├── architecture/
│ ├── star_schema.drawio
│ └── star_schema.png
│
├── data/
│ └── raw/
│
├── python/
│ └── profile_raw_data.py
│
├── sql/
│ ├── staging/
│ ├── transformations/
│ ├── gold/
│ │ ├── create_dim_customer.sql
│ │ ├── create_dim_product.sql
│ │ ├── create_dim_date.sql
│ │ └── create_fact_sales.sql
│ └── validation/
│ └── validate_star_schema.sql
│
├── workflows/
│ └── retail_sales_workflow.yaml
│
├── screenshots/
│ ├── gcs_raw_files.png
│ ├── bigquery_gold_tables.png
│ ├── bigquery_validation.png
│ └── workflow_execution_success.png
│
├── README.md
└── .gitignore
How to Reproduce
Obtain the Olist source CSV files.
Place the source files under data/raw/.
Run the Python profiling script:
python python/profile_raw_data.py
Upload the source CSV files to a date-partitioned GCS raw path.
Create the BigQuery raw_staging dataset.
Load the four CSV files into the staging tables.
Create the analytics_gold dataset.
Execute the SQL files under sql/gold/.
Run the validation queries under sql/validation/.
Deploy workflows/retail_sales_workflow.yaml to Google Cloud Workflows.
Execute the workflow and verify successful completion.
Key Learnings
This project demonstrates practical experience with:

Building a cloud-based batch data pipeline
Organizing raw data in Google Cloud Storage
Loading source data into BigQuery
Profiling source data before transformation
Validating business keys and referential integrity
Implementing SQL transformations using CTEs and window functions
Designing a dimensional Star Schema
Defining a fact-table grain
Generating surrogate keys
Handling missing values based on business meaning
Implementing defensive deduplication
Validating analytical relationships
Orchestrating BigQuery transformations using Google Cloud Workflows
Structuring a reproducible data-engineering project in GitHub
Project Status
Completed and tested.

The raw ingestion, staging layer, Star Schema transformations, analytical validation, and workflow orchestration were implemented and successfully executed.


Apache Airflow Integration
Overview
The original Retail Sales Batch ETL project used Google Cloud Workflows to orchestrate BigQuery transformations.

The project was subsequently extended with Apache Airflow 3.4.0 to demonstrate workflow scheduling, task dependencies, parallel processing, automated retries, data quality validation, monitoring, and failure recovery.

Apache Airflow was deployed on a Google Cloud Compute Engine VM running Ubuntu Linux.

This is a self-initiated data engineering portfolio project.

Technologies Used
Apache Airflow 3.4.0
Python 3.12
Google Cloud Compute Engine
Google Cloud Storage
Google BigQuery
BigQuery Standard SQL
Google Cloud IAM
Git and GitHub
End-to-End Architecture



Olist CSV Files
       |
       v
Google Cloud Storage
       |
       v
Apache Airflow
       |
       v
GCS Source File Validation
       |
       v
Parallel GCS-to-BigQuery Ingestion
       |
       v
BigQuery Staging Tables
       |
       v
Automated Row-Count Validation
       |
       v
Referential Integrity Validation
       |
       v
Parallel Dimension Transformations
       |
       +---- dim_customer
       +---- dim_product
       +---- dim_date
       |
       v
fact_sales
       |
       v
Gold Data Quality Validation
       |
       v
Pipeline Success
Airflow DAGs
Three Airflow DAGs were implemented.

1. retail_sales_ingestion_test
Automates ingestion of four Olist CSV files from GCS into BigQuery.

Features:

Four parallel ingestion tasks
GCSToBigQueryOperator
Explicit BigQuery schemas
WRITE_TRUNCATE for repeatable full-refresh loads
Automated staging row-count validation
2. retail_sales_transformations
Orchestrates the existing Star Schema transformations.

Features:

BigQueryInsertJobOperator
Parallel dimension transformations
Fact table dependency management
Customer-key validation
Gold data quality assertions
Automatic retries
3. retail_sales_end_to_end
Combines ingestion, transformations, and validation into one end-to-end batch pipeline.

The final implementation contains 15 Airflow tasks.

Pipeline stages:

Validate GCS source files.
Load four CSV files into BigQuery staging.
Validate staging row counts.
Validate customer-to-order referential integrity.
Build customer, product, and date dimensions.
Build the sales fact table.
Execute Gold data quality checks.
Isolated Testing
To protect the original warehouse, Airflow integration testing uses separate staging tables and a separate Gold dataset.

Test staging tables:

olist_customers_airflow_test
olist_orders_airflow_test
olist_order_items_airflow_test
olist_products_airflow_test
Test Gold dataset:

analytics_gold_airflow_test

The original raw_staging and analytics_gold tables remain separate from the isolated integration environment.

Data Quality Validation
The pipeline implements automated checks for:

Expected staging row counts
Customer-to-order referential integrity
Unique and non-NULL dimension keys
Duplicate order line items
NULL fact foreign keys
Negative revenue
Expected fact table row count
Orphan dimension references
BigQuery ASSERT statements are used to fail validation tasks when data quality conditions are violated.

Verified Results
The end-to-end pipeline executed successfully with all 15 tasks.

The final isolated Gold tables contained:

Table	Row Count
dim_customer	99,441
dim_product	32,951
dim_date	634
fact_sales	112,650
Scheduling and Retries
Apache Airflow scheduling was tested using a two-minute cron schedule in a practice DAG.

Automatic retries were implemented and tested using:

retries=2
retry_delay=30 seconds
The final end-to-end DAG uses manual triggering (schedule=None) to avoid unnecessary executions.

Monitoring and Troubleshooting
Hands-on troubleshooting exercises included:

Investigating missing DAG registrations.
Resolving DAG import errors.
Inspecting task execution logs.
Simulating Python task failures.
Recovering failed tasks manually.
Configuring automatic retries.
Observing retry exhaustion.
Troubleshooting BigQuery SQL errors.
Clearing failed tasks without rerunning successful upstream tasks.
These exercises demonstrated practical Airflow monitoring, debugging, and recovery techniques.

Google Cloud Authentication
Airflow uses a dedicated Google Cloud service account attached to the Compute Engine VM.

Authentication uses Application Default Credentials.

No service account JSON key is required.

IAM permissions were configured for the required GCS bucket and BigQuery datasets.

Project Status
Completed and tested.

The Apache Airflow implementation successfully orchestrated GCS source validation, parallel BigQuery ingestion, staging validation, Star Schema transformations, and automated Gold data quality checks.

The original Google Cloud Workflows implementation is retained as an alternative orchestration approach.


Automated Airflow Failure Alerts
The Retail Sales Airflow pipeline includes automated email notifications for task failures.

Implementation
Apache Airflow SMTP Provider
Gmail SMTP with STARTTLS
Airflow on_failure_callback
Dedicated smtp_default connection
Task-level failure notifications
Alert Details
Failure notifications include:

DAG ID
Failed task ID
DAG run ID
Failure status
Exception details
Testing and Troubleshooting
A separate alert integration test DAG was created to simulate task failures without modifying warehouse data.

During initial testing, email delivery failed because the SMTP connection was missing the sender email address.

The issue was identified through Airflow callback logs and resolved by configuring the SMTP sender address.

A subsequent controlled failure successfully triggered an email notification.

Security
SMTP credentials are configured through an Airflow connection rather than stored in DAG source code.

The alerting integration was tested independently before being added to the main 15-task pipeline.
