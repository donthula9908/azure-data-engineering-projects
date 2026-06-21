"""
Generic SCD Type 2 handler for Gold layer dimension tables.
Tracks full history of changes with effective dates and current flag.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, sha2, concat_ws, current_timestamp, lit, when,
    coalesce, to_date
)
from pyspark.sql.types import StringType
from delta.tables import DeltaTable
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()

HIGH_DATE = "9999-12-31"


def compute_hash_key(df: DataFrame, business_key_cols: list[str]) -> DataFrame:
    return df.withColumn(
        "bk_hash",
        sha2(concat_ws("||", *[col(c).cast(StringType()) for c in business_key_cols]), 256),
    )


def compute_row_hash(df: DataFrame, tracked_cols: list[str]) -> DataFrame:
    return df.withColumn(
        "row_hash",
        sha2(concat_ws("||", *[coalesce(col(c).cast(StringType()), lit("__null__")) for c in tracked_cols]), 256),
    )


def apply_scd_type2(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    business_key_cols: list[str],
    tracked_cols: list[str],
    effective_date_col: str = None,
) -> None:
    """
    Applies SCD Type 2 merge to the target Delta table.
    - New rows: inserted as current (is_current=True, end_date=9999-12-31)
    - Changed rows: old record closed (is_current=False, end_date=today), new record inserted
    - Unchanged rows: no action
    """
    effective_date = (
        source_df.select(col(effective_date_col).cast("date")).distinct().collect()[0][0]
        if effective_date_col
        else datetime.now(timezone.utc).date()
    )
    effective_date_str = str(effective_date)

    source_df = compute_hash_key(source_df, business_key_cols)
    source_df = compute_row_hash(source_df, tracked_cols)
    source_df = (
        source_df.withColumn("effective_start_date", lit(effective_date_str).cast("date"))
        .withColumn("effective_end_date", lit(HIGH_DATE).cast("date"))
        .withColumn("is_current", lit(True))
        .withColumn("_updated_at", current_timestamp())
    )

    if not DeltaTable.isDeltaTable(spark, target_path):
        source_df.write.format("delta").mode("overwrite").save(target_path)
        logger.info("Initial load complete to %s", target_path)
        return

    target = DeltaTable.forPath(spark, target_path)

    bk_join = " AND ".join([f"target.{c} = source.{c}" for c in business_key_cols])
    merge_condition = f"target.is_current = true AND {bk_join}"

    (
        target.alias("target")
        .merge(source_df.alias("source"), merge_condition)
        .whenMatchedUpdate(
            condition="target.row_hash <> source.row_hash",
            set={
                "is_current": "false",
                "effective_end_date": f"cast('{effective_date_str}' as date)",
                "_updated_at": "current_timestamp()",
            },
        )
        .execute()
    )

    existing_keys = (
        target.toDF()
        .filter(col("is_current") == True)
        .select("bk_hash", "row_hash")
    )

    new_rows = source_df.join(
        existing_keys.withColumnRenamed("row_hash", "_existing_hash"),
        on="bk_hash",
        how="left",
    ).filter(
        col("_existing_hash").isNull() | (col("row_hash") != col("_existing_hash"))
    ).drop("_existing_hash")

    new_count = new_rows.count()
    if new_count > 0:
        new_rows.write.format("delta").mode("append").save(target_path)
        logger.info("Inserted %d new/changed rows into SCD2 table at %s", new_count, target_path)

    spark.sql(f"OPTIMIZE delta.`{target_path}` ZORDER BY (bk_hash, is_current)")
