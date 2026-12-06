ASSERT (
    SELECT COUNT(*) = 0
    FROM `retail-sales-de-srihitha.raw_staging.olist_orders_airflow_test` AS o
    LEFT JOIN `retail-sales-de-srihitha.raw_staging.olist_customers_airflow_test` AS c
        ON o.customer_id = c.customer_id
    WHERE c.customer_id IS NULL
) AS 'Orphan orders detected: customer_id missing in customers table';
