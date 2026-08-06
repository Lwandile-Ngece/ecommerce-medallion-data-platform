# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer: business-ready analytics tables
# MAGIC Builds reporting-focused Delta tables from the silver dimensions and the
# MAGIC bronze fact tables.
# MAGIC
# MAGIC Tables produced:
# MAGIC - `ecommerce.gold.fact_order_items`: one row per order line with customer
# MAGIC   and product context for downstream BI.
# MAGIC - `ecommerce.gold.fact_daily_sales`: one row per day, product, and region
# MAGIC   with aggregate revenue and order metrics.
# MAGIC
# MAGIC Run this notebook after the bronze and silver notebooks have completed.

# COMMAND ----------

CATALOG = "ecommerce"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GOLD_SCHEMA}")

from pyspark.sql import functions as F

customers = (
    spark.table(f"{CATALOG}.{SILVER_SCHEMA}.dim_customers")
    .filter(F.col("is_current") == True)
    .select("customer_id", "first_name", "last_name", "email", "city", "region", "country")
)

products = (
    spark.table(f"{CATALOG}.{SILVER_SCHEMA}.dim_products")
    .filter(F.col("is_current") == True)
    .select("product_id", "product_name", "sku", "category_id", "price")
)

orders = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.orders")
order_items = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.order_items")

# COMMAND ----------

fact_order_items = (
    orders
    .join(order_items, "order_id", "left")
    .join(customers, "customer_id", "left")
    .join(products, "product_id", "left")
    .withColumn("line_revenue", F.col("quantity") * F.col("unit_price"))
    .select(
        "order_id",
        "customer_id",
        "warehouse_id",
        "order_date",
        "status",
        "shipped_date",
        "delivered_date",
        "order_item_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_revenue",
        "first_name",
        "last_name",
        "email",
        "city",
        "region",
        "country",
        "product_name",
        "sku",
        "category_id",
        "price",
    )
)

(
    fact_order_items.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.fact_order_items")
)

print(f"Built {CATALOG}.{GOLD_SCHEMA}.fact_order_items")

# COMMAND ----------

fact_daily_sales = (
    fact_order_items
    .groupBy(
        F.to_date(F.col("order_date")).alias("order_date"),
        "product_id",
        "sku",
        "product_name",
        "region",
        "country",
    )
    .agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("quantity").alias("units_sold"),
        F.sum("line_revenue").alias("gross_revenue"),
    )
)

(
    fact_daily_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.fact_daily_sales")
)

print(f"Built {CATALOG}.{GOLD_SCHEMA}.fact_daily_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity check
# MAGIC Verify that the gold tables contain populated data.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{GOLD_SCHEMA}.fact_order_items").limit(10))
display(spark.table(f"{CATALOG}.{GOLD_SCHEMA}.fact_daily_sales").limit(10))
