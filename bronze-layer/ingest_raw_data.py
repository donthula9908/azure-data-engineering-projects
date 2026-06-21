"""
Bronze layer ingestion utilities — raw data landing from ADF-triggered Databricks jobs.
Handles SQL Server, REST API, and Event Hub sources with Auto Loader.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, lit, input_file_name, sha2, concat_ws
)
from pyspark.sql.types import StructType
from delta.tables import DeltaTable
import logging

logger = logging.getLogger(__name__)

spark = SparkSession.builder.getOrCreate()


def ingest_sql_server_to_bronze(
    jdbc_url: str,
    table_name: str,
    bronze_path: str,
    watermark_column: str = "modified_date",
    last_watermark: str = "1900-01-01",
) -> int:
    """
    Incremental JDBC ingestion from SQL Server using watermark-based change tracking.
    Returns count of records written.
    """
    query = f"""
        (SELECT *, GETDATE() AS _extracted_at
         FROM {table_name}
         WHERE {watermark_column} > '{last_watermark}') AS incremental
    """

    df = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", query)
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .option("fetchsize", "10000")
        .option("numPartitions", "8")
        .option("partitionColumn", "id")
        .option("lowerBound", "1")
        .option("upperBound", "10000000")
        .load()
    )

    df_with_meta = df.withColumn("_source_table", lit(table_name)).withColumn(
        "_ingestion_timestamp", current_timestamp()
    )

    record_count = df_with_meta.count()

    (
        df_with_meta.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("_ingestion_date")
        .save(f"{bronze_path}/{table_name}")
    )

    logger.info("Ingested %d records from %s to bronze", record_count, table_name)
    return record_count


def ingest_api_to_bronze(
    endpoint: str,
    api_key: str,
    bronze_path: str,
    dataset_name: str,
    schema: StructType = None,
) -> int:
    """
    REST API ingestion using spark-based HTTP reading (via pandas bridge for small payloads)
    or Auto Loader for file-based API drops.
    """
    import requests
    import json
    from pyspark.sql import Row

    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    response = requests.get(endpoint, headers=headers, timeout=30)
    response.raise_for_status()

    payload = response.json()
    records = payload.get("data", payload) if isinstance(payload, dict) else payload

    rdd = spark.sparkContext.parallelize(records)
    df = spark.read.json(rdd) if schema is None else spark.read.schema(schema).json(rdd)

    df_with_meta = (
        df.withColumn("_source_endpoint", lit(endpoint))
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_raw_hash", sha2(concat_ws("|", *df.columns), 256))
    )

    record_count = df_with_meta.count()

    (
        df_with_meta.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(f"{bronze_path}/{dataset_name}")
    )

    return record_count


def ingest_files_auto_loader(
    source_path: str,
    bronze_path: str,
    dataset_name: str,
    file_format: str = "json",
    schema: StructType = None,
    checkpoint_path: str = None,
) -> None:
    """
    Auto Loader streaming ingestion for files landing in ADLS Gen2.
    Supports JSON, CSV, Parquet, Avro with schema inference or explicit schema.
    """
    checkpoint_location = checkpoint_path or f"{bronze_path}/_checkpoints/{dataset_name}"

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{checkpoint_location}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.maxFilesPerTrigger", 1000)
    )

    if schema:
        reader = reader.schema(schema)

    stream_df = (
        reader.load(source_path)
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingestion_timestamp", current_timestamp())
    )

    (
        stream_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_location)
        .option("mergeSchema", "true")
        .partitionBy("_ingestion_date")
        .trigger(availableNow=True)
        .start(f"{bronze_path}/{dataset_name}")
        .awaitTermination()
    )
