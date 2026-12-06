ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_key)
    FROM `retail-sales-de-srihitha.analytics_gold.dim_customer`
)
AS 'Duplicate or NULL customer keys detected';
