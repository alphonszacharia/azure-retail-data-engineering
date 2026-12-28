from pyspark import pipelines as dp


# Customer Dimension
@dp.materialized_view(name="retail_catalog.gold.dim_customer")
def dim_customer():
    return spark.sql("""
        WITH versions AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id
                    ORDER BY __START_AT
                ) AS version_number
            FROM retail_catalog.silver.customers
        )
        SELECT
            SHA2(CONCAT(
                CAST(customer_id AS STRING),
                '|',
                CAST(__START_AT AS STRING)
            ), 256) AS customer_key,
            customer_id,
            customer_name,
            city,
            state,
            CASE
                WHEN version_number = 1
                THEN TIMESTAMP '1900-01-01 00:00:00'
                ELSE __START_AT
            END AS valid_from,
            __START_AT AS recorded_from,
            __END_AT AS valid_to,
            __END_AT IS NULL AS is_current
        FROM versions
    """)


# Product Dimension
@dp.materialized_view(name="retail_catalog.gold.dim_product")
def dim_product():
    return spark.sql("""
        SELECT
            product_id,
            product_name,
            category,
            price AS current_price
        FROM retail_catalog.silver.products
    """)


# Store Dimension
@dp.materialized_view(name="retail_catalog.gold.dim_store")
def dim_store():
    return spark.sql("""
        SELECT
            store_id,
            store_name,
            city,
            state
        FROM retail_catalog.silver.stores
    """)


# Date Dimension
@dp.materialized_view(name="retail_catalog.gold.dim_date")
def dim_date():
    return spark.sql("""
        WITH date_range AS (
            SELECT
                MIN(TO_DATE(sale_date)) AS min_date,
                MAX(TO_DATE(sale_date)) AS max_date
            FROM retail_catalog.silver.sales
        ),
        dates AS (
            SELECT EXPLODE(
                SEQUENCE(min_date, max_date, INTERVAL 1 DAY)
            ) AS calendar_date
            FROM date_range
        )
        SELECT
            CAST(DATE_FORMAT(calendar_date, 'yyyyMMdd')
                AS INT) AS date_key,
            calendar_date,
            YEAR(calendar_date) AS year,
            QUARTER(calendar_date) AS quarter,
            MONTH(calendar_date) AS month_number,
            DATE_FORMAT(calendar_date, 'MMMM') AS month_name,
            DAYOFMONTH(calendar_date) AS day,
            DATE_FORMAT(calendar_date, 'EEEE') AS day_name
        FROM dates
    """)


# Sales Fact
@dp.materialized_view(name="retail_catalog.gold.fact_sales")
def fact_sales():
    return spark.sql("""
        SELECT
            s.sale_id,
            s.customer_id,
            c.customer_key,
            s.product_id,
            s.store_id,
            CAST(DATE_FORMAT(s.sale_date, 'yyyyMMdd')
                AS INT) AS date_key,
            s.sale_date,
            s.quantity,
            s.unit_price,
            s.sales_amount
        FROM retail_catalog.silver.sales s
        LEFT JOIN retail_catalog.gold.dim_customer c
            ON s.customer_id = c.customer_id
            AND s.sale_date >= c.valid_from
            AND (
                s.sale_date < c.valid_to
                OR c.valid_to IS NULL
            )
    """)


# Daily Sales Summary
@dp.materialized_view(name="retail_catalog.gold.daily_sales_summary")
def daily_sales_summary():
    return spark.sql("""
        SELECT
            TO_DATE(sale_date) AS sales_date,
            COUNT(*) AS total_transactions,
            SUM(quantity) AS total_quantity,
            SUM(sales_amount) AS total_revenue,
            COUNT(DISTINCT customer_id) AS unique_customers
        FROM retail_catalog.gold.fact_sales
        GROUP BY TO_DATE(sale_date)
    """)