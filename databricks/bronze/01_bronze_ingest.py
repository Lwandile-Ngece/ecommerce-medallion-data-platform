# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer Ingestion
# MAGIC Uses Databricks Auto Loader (`cloudFiles`) to incrementally ingest the
# MAGIC raw Parquet files landed by `extraction/extract.py` into Delta bronze
# MAGIC tables. Auto Loader tracks which files it has already processed via
# MAGIC its checkpoint, so re-running this notebook only picks up files from
# MAGIC new extraction cycles rather than reprocessing everything.
# MAGIC
# MAGIC Re-run this notebook any time after `extraction/extract.py` lands a
# MAGIC new batch — it's designed to be safe to run repeatedly.

# COMMAND ----------

CATALOG = "ecommerce"
BRONZE_SCHEMA = "bronze"
RAW_VOLUME = "raw_landing"
CHECKPOINT_VOLUME = "checkpoints"

TABLES = [
    "categories", "warehouses", "products",
    "customers", "inventory", "orders", "order_items",
]

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {BRONZE_SCHEMA}")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col


def ingest_table(table_name: str):
    source_path = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{RAW_VOLUME}/{table_name}/"
    checkpoint_path = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{CHECKPOINT_VOLUME}/{table_name}/"
    schema_location = checkpoint_path + "_schema"
    target_table = f"{CATALOG}.{BRONZE_SCHEMA}.{table_name}"

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(source_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path"))
    )

    query = (
        df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint_path)
        .outputMode("append")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()
    print(f"[{table_name}] ingested into {target_table}")


# COMMAND ----------

for t in TABLES:
    ingest_table(t)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity check
# MAGIC Row counts per bronze table, and a peek at the ingestion metadata
# MAGIC columns (`_ingested_at`, `_source_file`) that give you lineage back to
# MAGIC the exact extract file each row came from.

# COMMAND ----------

for t in TABLES:
    count = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.{t}").count()
    print(f"{t}: {count} rows")