from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

base_path = (
    "abfss://landing@stretailde002.dfs.core.windows.net"
)

def read_data(table_name):

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("pathGlobFilter", "*.csv")
        .option("cloudFiles.inferColumnTypes", "false")
        .load(f"{base_path}/{table_name}/")
        .withColumn("ingestion_time", current_timestamp())
        .withColumn("source_file", col("_metadata.file_path"))
    )


@dp.table
def customers():
    return read_data("customers")


@dp.table
def products():
    return read_data("products")


@dp.table
def stores():
    return read_data("stores")


@dp.table
def sales():
    return read_data("sales")