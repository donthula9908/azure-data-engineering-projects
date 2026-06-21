"""
Silver layer transformation for sales data.
Applies cleansing, deduplication, schema enforcement, and joins with reference data.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, trim, upper, lower, when, coalesce, lit, regexp_replace,
    to_date, to_timestamp, datediff, current_date, row_number, sha2,
    concat_ws, unix_timestamp, from_unixtime, round as spark_round
)
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType, IntegerType, StringType
from delta.tables import DeltaTable
import logging

logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

BRONZE_PATH = spark.conf.get("pipeline.bronze_path")
SILVER_PATH = spark.conf.get("pipeline.silver_path")


def read_bronze_sales(bronze_path: str) -> DataFrame:
    return spark.read.format("delta").load(f"{bronze_path}/sales_orders")


def cleanse_sales(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("order_id", trim(col("order_id")))
        .withColumn("customer_id", trim(col("customer_id")))
        .withColumn("product_sku", upper(trim(col("product_sku"))))
        .withColumn("store_code", upper(trim(col("store_code"))))
        .withColumn("sales_amount",
            when(col("sales_amount") < 0, lit(None))
            .otherwise(col("sales_amount").cast(DecimalType(18, 2)))
        )
        .withColumn("quantity",
            when(col("quantity") <= 0, lit(None))
            .otherwise(col("quantity").cast(IntegerType()))
        )
        .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
        .withColumn("ship_date", to_date(col("ship_date"), "yyyy-MM-dd"))
        .withColumn("days_to_ship",
            when(
                col("ship_date").isNotNull() & col("order_date").isNotNull(),
                datediff(col("ship_date"), col("order_date"))
            ).otherwise(lit(None))
        )
        .filter(col("order_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("order_date").isNotNull())
    )


def deduplicate_sales(df: DataFrame) -> DataFrame:
    """Keep the most recently modified record per order_id."""
    window = Window.partitionBy("order_id").orderBy(col("_ingestion_timestamp").desc())
    return (
        df.withColumn("_row_num", row_number().over(window))
        .filter(col("_row_num") == 1)
        .drop("_row_num")
    )


def add_surrogate_key(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "sales_key",
        sha2(concat_ws("||", col("order_id"), col("order_date").cast(StringType())), 256)
    )


def upsert_to_silver(df: DataFrame, silver_path: str) -> None:
    target_path = f"{silver_path}/sales_orders"

    if DeltaTable.isDeltaTable(spark, target_path):
        target = DeltaTable.forPath(spark, target_path)
        (
            target.alias("target")
            .merge(df.alias("source"), "target.order_id = source.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("order_date")
            .save(target_path)
        )

    spark.sql(f"OPTIMIZE delta.`{target_path}` ZORDER BY (customer_id, product_sku)")


def run_silver_sales_pipeline():
    logger.info("Starting Silver sales transformation")

    bronze_df = read_bronze_sales(BRONZE_PATH)
    cleansed_df = cleanse_sales(bronze_df)
    deduped_df = deduplicate_sales(cleansed_df)
    final_df = add_surrogate_key(deduped_df)

    record_count = final_df.count()
    logger.info("Writing %d records to Silver", record_count)

    upsert_to_silver(final_df, SILVER_PATH)
    logger.info("Silver sales pipeline complete")


if __name__ == "__main__":
    run_silver_sales_pipeline()
