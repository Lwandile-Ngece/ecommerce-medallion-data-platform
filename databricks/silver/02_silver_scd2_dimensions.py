# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer: SCD Type 2 Dimensions
# MAGIC
# MAGIC Builds historized dimension tables for `customers` and `products` from
# MAGIC their bronze tables.
# MAGIC
# MAGIC **Why this works without a MERGE:** `extraction/extract.py` pulls rows
# MAGIC incrementally based on `updated_at`, so every time a source record
# MAGIC changes, bronze gains a *new row* for that same business key rather
# MAGIC than overwriting the old one — bronze is effectively an append-only
# MAGIC change log. That means we can reconstruct full SCD2 history directly
# MAGIC from bronze using window functions: order each key's rows by
# MAGIC `updated_at`, and each row's `effective_end_date` is simply the next
# MAGIC row's `updated_at`.
# MAGIC
# MAGIC This notebook rebuilds the silver dimension from scratch each run
# MAGIC (correctness-first, fine at this data scale). For very large history
# MAGIC you'd instead do a proper incremental `MERGE INTO` that only closes
# MAGIC out and inserts rows affected by the latest batch — worth doing later
# MAGIC as a "v2" if you want to demonstrate that pattern too.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql.functions import col, lead, row_number, coalesce, lit

CATALOG = "ecommerce"
FAR_FUTURE = "9999-12-31 00:00:00"


def build_scd2(bronze_table: str, silver_table: str, pk_col: str, order_col: str = "updated_at"):
    bronze_df = spark.table(bronze_table).dropDuplicates([pk_col, order_col])

    w_asc = Window.partitionBy(pk_col).orderBy(col(order_col))
    w_desc = Window.partitionBy(pk_col).orderBy(col(order_col).desc())

    scd2_df = (
        bronze_df
        .withColumn("effective_start_date", col(order_col))
        .withColumn(
            "effective_end_date",
            coalesce(lead(col(order_col)).over(w_asc), lit(FAR_FUTURE).cast("timestamp")),
        )
        .withColumn("is_current", row_number().over(w_desc) == 1)
    )

    (
        scd2_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_table)
    )
    print(f"Rebuilt {silver_table}: {scd2_df.count()} historized rows")


# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

build_scd2(f"{CATALOG}.bronze.customers", f"{CATALOG}.silver.dim_customers", pk_col="customer_id")
build_scd2(f"{CATALOG}.bronze.products", f"{CATALOG}.silver.dim_products", pk_col="product_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity check
# MAGIC A customer or product that's changed at least once should show
# MAGIC multiple rows, exactly one of which has `is_current = true`.

# COMMAND ----------

display(
    spark.table(f"{CATALOG}.silver.dim_customers")
    .groupBy("customer_id")
    .count()
    .filter("count > 1")
    .limit(10)
)