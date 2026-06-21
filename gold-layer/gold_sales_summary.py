"""
Gold layer — Daily and monthly sales aggregation fact tables.
Reads from Silver Delta tables and writes business-ready aggregations.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, sum as spark_sum, count, countDistinct, avg, max as spark_max,
    min as spark_min, round as spark_round, date_trunc, year, month,
    quarter, dayofweek, lit, current_timestamp, when
)
from pyspark.sql.types import DecimalType
from delta.tables import DeltaTable
import logging

logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

SILVER_PATH = spark.conf.get("pipeline.silver_path")
GOLD_PATH = spark.conf.get("pipeline.gold_path")


def build_daily_sales_summary(silver_path: str) -> DataFrame:
    orders = spark.read.format("delta").load(f"{silver_path}/sales_orders")
    products = spark.read.format("delta").load(f"{silver_path}/products")
    stores = spark.read.format("delta").load(f"{silver_path}/stores")

    return (
        orders
        .join(products.select("product_sku", "category", "brand", "unit_cost"), "product_sku", "left")
        .join(stores.select("store_code", "region", "country"), "store_code", "left")
        .groupBy(
            "order_date",
            "store_code", "region", "country",
            "product_sku", "category", "brand",
        )
        .agg(
            count("order_id").alias("order_count"),
            countDistinct("customer_id").alias("unique_customers"),
            spark_sum("quantity").alias("total_units_sold"),
            spark_round(spark_sum("sales_amount"), 2).alias("gross_revenue"),
            spark_round(spark_sum(col("quantity") * col("unit_cost")), 2).alias("total_cost"),
            spark_round(avg("days_to_ship"), 1).alias("avg_days_to_ship"),
            spark_max("sales_amount").alias("max_order_value"),
            spark_min("sales_amount").alias("min_order_value"),
        )
        .withColumn(
            "gross_margin",
            spark_round(
                (col("gross_revenue") - col("total_cost")) / col("gross_revenue") * 100, 2
            )
        )
        .withColumn("year", year("order_date"))
        .withColumn("month", month("order_date"))
        .withColumn("quarter", quarter("order_date"))
        .withColumn("day_of_week", dayofweek("order_date"))
        .withColumn("_gold_updated_at", current_timestamp())
    )


def write_gold_sales_summary(df: DataFrame, gold_path: str) -> None:
    target_path = f"{gold_path}/fct_daily_sales_summary"

    if DeltaTable.isDeltaTable(spark, target_path):
        target = DeltaTable.forPath(spark, target_path)
        (
            target.alias("t")
            .merge(
                df.alias("s"),
                """t.order_date = s.order_date
                   AND t.store_code = s.store_code
                   AND t.product_sku = s.product_sku"""
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("year", "month")
            .save(target_path)
        )

    spark.sql(f"OPTIMIZE delta.`{target_path}` ZORDER BY (store_code, product_sku)")
    logger.info("Gold daily sales summary refreshed at %s", target_path)


def run():
    logger.info("Building Gold sales summary")
    df = build_daily_sales_summary(SILVER_PATH)
    write_gold_sales_summary(df, GOLD_PATH)


if __name__ == "__main__":
    run()
