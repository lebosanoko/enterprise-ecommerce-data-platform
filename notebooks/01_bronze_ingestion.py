# Databricks notebook source
from pyspark.sql import functions as F

catalog = "ecommerce_platform"
schema = "bronze"

files = [
    "customers",
    "products",
    "orders",
    "order_items",
    "inventory",
    "payments"
]

base_path = "/Volumes/ecommerce_platform/bronze/raw_files"

for name in files:

    source_path = f"{base_path}/{name}.csv"

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("mode", "PERMISSIVE")
        .csv(source_path)
    )

    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.lit(f"{name}.csv"))
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{catalog}.{schema}.{name}_raw")
    )

    print(f"Table créée : {catalog}.{schema}.{name}_raw")

# COMMAND ----------


from pyspark.sql import functions as F

# Configuration
catalog = "ecommerce_platform"
schema = "bronze"

base_path = "/Volumes/ecommerce_platform/bronze/raw_files"

files = [
    "customers",
    "products",
    "orders",
    "order_items",
    "inventory",
    "payments"
]

# Vérifier le schéma cible
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# Ingestion CSV vers Delta
for name in files:

    source_path = f"{base_path}/{name}.csv"

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("mode", "PERMISSIVE")
        .csv(source_path)
    )

    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.lit(f"{name}.csv"))
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{catalog}.{schema}.{name}_raw")
    )

    print(f"Table créée : {name}_raw | Lignes : {df.count()}")


# COMMAND ----------

# MAGIC %sql SHOW TABLES IN ecommerce_platform.bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders
# MAGIC FROM ecommerce_platform.bronze.orders_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers_raw' AS table_name, COUNT(*) AS total_rows
# MAGIC FROM ecommerce_platform.bronze.customers_raw
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'products_raw', COUNT(*)
# MAGIC FROM ecommerce_platform.bronze.products_raw
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'orders_raw', COUNT(*)
# MAGIC FROM ecommerce_platform.bronze.orders_raw
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'order_items_raw', COUNT(*)
# MAGIC FROM ecommerce_platform.bronze.order_items_raw
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'inventory_raw', COUNT(*)
# MAGIC FROM ecommerce_platform.bronze.inventory_raw
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'payments_raw', COUNT(*)
# MAGIC FROM ecommerce_platform.bronze.payments_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     customer_id,
# MAGIC     _source_file,
# MAGIC     _ingested_at
# MAGIC FROM ecommerce_platform.bronze.orders_raw
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC     COUNT(*) - COUNT(DISTINCT order_id) AS duplicate_rows
# MAGIC FROM ecommerce_platform.bronze.orders_raw;