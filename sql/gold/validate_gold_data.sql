-- 1. Customer key validation
ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_key)
    FROM `retail-sales-de-srihitha.analytics_gold.dim_customer`
) AS 'Duplicate or NULL customer keys detected';


-- 2. Product key validation
ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT product_key)
    FROM `retail-sales-de-srihitha.analytics_gold.dim_product`
) AS 'Duplicate or NULL product keys detected';


-- 3. Date key validation
ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT date_key)
    FROM `retail-sales-de-srihitha.analytics_gold.dim_date`
) AS 'Duplicate or NULL date keys detected';


-- 4. Fact table grain validation
ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT
            order_id,
            order_item_id,
            COUNT(*) AS duplicate_count
        FROM `retail-sales-de-srihitha.analytics_gold.fact_sales`
        GROUP BY
            order_id,
            order_item_id
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate order line items detected';


-- 5. Missing foreign key validation
ASSERT (
    SELECT COUNT(*) = 0
    FROM `retail-sales-de-srihitha.analytics_gold.fact_sales`
    WHERE customer_key IS NULL
       OR product_key IS NULL
       OR date_key IS NULL
) AS 'NULL foreign keys detected';


-- 6. Negative revenue validation
ASSERT (
    SELECT COUNT(*) = 0
    FROM `retail-sales-de-srihitha.analytics_gold.fact_sales`
    WHERE revenue < 0
) AS 'Negative revenue detected';
