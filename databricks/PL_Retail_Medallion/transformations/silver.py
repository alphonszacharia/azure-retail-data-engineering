from pyspark import pipelines as dp
from pyspark.sql.functions import col


@dp.temporary_view
@dp.expect_all_or_drop({
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_customer_name": "customer_name IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL"
})
def customers_clean():

    return (
        spark.readStream
        .table("retail_catalog.bronze.customers")
        .selectExpr(
            "try_cast(customer_id AS INT) AS customer_id",
            "trim(customer_name) AS customer_name",
            "trim(city) AS city",
            "trim(state) AS state",
            "try_cast(created_at AS TIMESTAMP) AS created_at",
            "try_cast(updated_at AS TIMESTAMP) AS updated_at"
        )
    )


dp.create_streaming_table(
    name="retail_catalog.silver.customers"
)


dp.create_auto_cdc_flow(
    target="retail_catalog.silver.customers",
    source="customers_clean",
    keys=["customer_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=2,
    track_history_column_list=[
        "customer_name",
        "city",
        "state"
    ]
)

@dp.temporary_view
@dp.expect_all_or_drop({
    "valid_product_id": "product_id IS NOT NULL",
    "valid_price": "price > 0",
    "valid_updated_at": "updated_at IS NOT NULL"
})
def products_clean():

    return (
        spark.readStream
        .table("retail_catalog.bronze.products")
        .selectExpr(
            "try_cast(product_id AS INT) AS product_id",
            "trim(product_name) AS product_name",
            "trim(category) AS category",
            "try_cast(price AS DECIMAL(10,2)) AS price",
            "try_cast(created_at AS TIMESTAMP) AS created_at",
            "try_cast(updated_at AS TIMESTAMP) AS updated_at"
        )
    )


dp.create_streaming_table(
    name="retail_catalog.silver.products"
)


dp.create_auto_cdc_flow(
    target="retail_catalog.silver.products",
    source="products_clean",
    keys=["product_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=1
)
@dp.temporary_view
@dp.expect_all_or_drop({
    "valid_store_id": "store_id IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL"
})
def stores_clean():

    return (
        spark.readStream
        .table("retail_catalog.bronze.stores")
        .selectExpr(
            "try_cast(store_id AS INT) AS store_id",
            "trim(store_name) AS store_name",
            "trim(city) AS city",
            "trim(state) AS state",
            "try_cast(created_at AS TIMESTAMP) AS created_at",
            "try_cast(updated_at AS TIMESTAMP) AS updated_at"
        )
    )


dp.create_streaming_table(
    name="retail_catalog.silver.stores"
)


dp.create_auto_cdc_flow(
    target="retail_catalog.silver.stores",
    source="stores_clean",
    keys=["store_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=1
)

@dp.temporary_view
@dp.expect_all_or_drop({
    "valid_sale_id": "sale_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "valid_store_id": "store_id IS NOT NULL",
    "valid_quantity": "quantity > 0",
    "valid_price": "unit_price > 0",
    "valid_sale_date": "sale_date IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL"
})
def sales_clean():

    return (
        spark.readStream
        .table("retail_catalog.bronze.sales")
        .selectExpr(
            "try_cast(sale_id AS BIGINT) AS sale_id",
            "try_cast(customer_id AS INT) AS customer_id",
            "try_cast(product_id AS INT) AS product_id",
            "try_cast(store_id AS INT) AS store_id",
            "try_cast(quantity AS INT) AS quantity",
            "try_cast(unit_price AS DECIMAL(10,2)) AS unit_price",
            "try_cast(sale_date AS TIMESTAMP) AS sale_date",
            "try_cast(created_at AS TIMESTAMP) AS created_at",
            "try_cast(updated_at AS TIMESTAMP) AS updated_at"
        )
        .withColumn(
            "sales_amount",
            col("quantity") * col("unit_price")
        )
    )


dp.create_streaming_table(
    name="retail_catalog.silver.sales"
)


dp.create_auto_cdc_flow(
    target="retail_catalog.silver.sales",
    source="sales_clean",
    keys=["sale_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=1
)