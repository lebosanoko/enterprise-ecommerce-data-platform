# Databricks notebook source
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Configuration
catalog = "ecommerce_platform"
bronze = f"{catalog}.bronze"
silver = f"{catalog}.silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver}")

# Un identifiant commun à toute cette exécution du notebook.
execution_id = str(uuid4())

print(f"Schéma Silver prêt. Execution ID : {execution_id}")


# COMMAND ----------

def deduplicate_latest(df, keys):
    """
    Déduplique sur une ou plusieurs clés métier.
    Priorité à l'ingestion la plus récente, puis empreinte SHA-256
    pour rendre le choix reproductible en cas d'égalité.
    """
    fingerprint_columns = sorted(df.columns)

    df_with_fingerprint = df.withColumn(
        "_dedup_fingerprint",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(column) for column in fingerprint_columns])
            ),
            256
        )
    )

    window = Window.partitionBy(*keys).orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_dedup_fingerprint").desc()
    )

    return (
        df_with_fingerprint
        .withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_dedup_fingerprint")
    )


def write_quarantine(df, table_name, source_table):
    """
    Ajoute les rejets à l'historique Delta.
    Ajoute explicitement les colonnes d'audit manquantes aux tables existantes
    avant l'append, puis conserve chaque exécution dans l'historique.
    """
    full_table_name = f"{silver}.{table_name}"

    audit_columns = {
        "rejection_reason": "STRING",
        "rejected_at": "TIMESTAMP",
        "execution_id": "STRING",
        "rejected_from": "STRING",
    }

    # Delta mergeSchema ne suffit pas à garantir l'évolution du schéma
    # dans tous les chemins d'exécution : on sécurise d'abord la table cible.
    if spark.catalog.tableExists(full_table_name):
        existing_columns = {
            column.lower() for column in spark.table(full_table_name).columns
        }

        for column_name, data_type in audit_columns.items():
            if column_name not in existing_columns:
                spark.sql(
                    f"ALTER TABLE {full_table_name} "
                    f"ADD COLUMNS ({column_name} {data_type})"
                )
                print(
                    f"Colonne ajoutée à {full_table_name} : "
                    f"{column_name} {data_type}"
                )

    audited_df = (
        df
        .withColumn("rejected_at", F.current_timestamp())
        .withColumn("execution_id", F.lit(execution_id))
        .withColumn("rejected_from", F.lit(source_table))
    )

    rejected_count = audited_df.count()

    (
        audited_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(full_table_name)
    )

    print(
        f"{table_name} : {rejected_count} rejet(s) ajouté(s) "
        f"à l'historique (execution_id={execution_id})."
    )


# COMMAND ----------

# ORDERS

orders = spark.table(f"{bronze}.orders_raw")
orders_silver = deduplicate_latest(orders, ["order_id"]).withColumn(
    "_processed_at", F.current_timestamp()
)

(
    orders_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.orders")
)

print("Orders Bronze :", orders.count())
print("Orders Silver :", orders_silver.count())
print("Orders doublons supprimés :", orders.count() - orders_silver.count())


# COMMAND ----------

# CUSTOMERS

customers = spark.table(f"{bronze}.customers_raw")
customers_deduplicated = deduplicate_latest(customers, ["customer_id"])

customers_silver = (
    customers_deduplicated
    .withColumn("city", F.trim(F.col("city")))
    .withColumn(
        "city",
        F.when(
            F.col("city").isNull() | (F.col("city") == ""),
            "UNKNOWN"
        ).otherwise(F.col("city"))
    )
    .withColumn("_processed_at", F.current_timestamp())
)

(
    customers_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.customers")
)

print("Customers Bronze :", customers.count())
print("Customers Silver :", customers_silver.count())
print(
    "Customers villes UNKNOWN :",
    customers_silver.filter(F.col("city") == "UNKNOWN").count()
)


# COMMAND ----------

# PRODUCTS

products = spark.table(f"{bronze}.products_raw")
products_deduplicated = deduplicate_latest(products, ["product_id"])

products_clean = (
    products_deduplicated
    .withColumn("category", F.trim(F.col("category")))
    .withColumn(
        "category",
        F.when(
            F.col("category").isNull() | (F.col("category") == ""),
            "UNKNOWN"
        ).otherwise(F.col("category"))
    )
)

products_invalid = (
    products_clean
    .filter(F.col("unit_cost").isNull() | (F.col("unit_cost") < 0))
    .withColumn(
        "rejection_reason",
        F.when(F.col("unit_cost").isNull(), F.lit("unit_cost IS NULL"))
         .otherwise(F.lit("unit_cost < 0"))
    )
)

products_silver = (
    products_clean
    .filter(F.col("unit_cost").isNotNull() & (F.col("unit_cost") >= 0))
    .withColumn("_processed_at", F.current_timestamp())
)

(
    products_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.products")
)

write_quarantine(products_invalid, "products_quarantine", "products_raw")

print("Products Bronze :", products.count())
print("Products Silver :", products_silver.count())
print("Products invalides :", products_invalid.count())


# COMMAND ----------

# ORDER ITEMS

items = spark.table(f"{bronze}.order_items_raw")
items_deduplicated = deduplicate_latest(items, ["order_item_id"])

items_invalid = (
    items_deduplicated
    .filter(F.col("quantity").isNull() | (F.col("quantity") <= 0))
    .withColumn(
        "rejection_reason",
        F.when(F.col("quantity").isNull(), F.lit("quantity IS NULL"))
         .otherwise(F.lit("quantity <= 0"))
    )
)

items_valid = items_deduplicated.filter(
    F.col("quantity").isNotNull() & (F.col("quantity") > 0)
)

items_silver = (
    items_valid
    .withColumn("discount_missing", F.col("discount_rate").isNull())
    .withColumn("_processed_at", F.current_timestamp())
)

(
    items_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.order_items")
)

write_quarantine(
    items_invalid,
    "order_items_quarantine",
    "order_items_raw"
)

print("Order items Bronze :", items.count())
print("Order items dédupliqués :", items_deduplicated.count())
print("Order items Silver :", items_silver.count())
print("Order items invalides :", items_invalid.count())
print(
    "Remises manquantes :",
    items_silver.filter(F.col("discount_missing")).count()
)


# COMMAND ----------

# PAYMENTS

payments = spark.table(f"{bronze}.payments_raw")
payments_deduplicated = deduplicate_latest(payments, ["payment_id"])

payments_invalid = (
    payments_deduplicated
    .filter(F.col("amount").isNull() | (F.col("amount") < 0))
    .withColumn(
        "rejection_reason",
        F.when(F.col("amount").isNull(), F.lit("amount IS NULL"))
         .otherwise(F.lit("amount < 0"))
    )
)

payments_silver = (
    payments_deduplicated
    .filter(F.col("amount").isNotNull() & (F.col("amount") >= 0))
    .withColumn("_processed_at", F.current_timestamp())
)

(
    payments_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.payments")
)

write_quarantine(
    payments_invalid,
    "payments_quarantine",
    "payments_raw"
)

print("Payments Bronze :", payments.count())
print("Payments Silver :", payments_silver.count())
print("Payments invalides :", payments_invalid.count())


# COMMAND ----------

# INVENTORY

inventory = spark.table(f"{bronze}.inventory_raw")

inventory_deduplicated = deduplicate_latest(
    inventory,
    ["product_id", "warehouse_id", "snapshot_date"]
)

inventory_invalid = (
    inventory_deduplicated
    .filter(
        F.col("stock_quantity").isNull() |
        (F.col("stock_quantity") < 0)
    )
    .withColumn(
        "rejection_reason",
        F.when(
            F.col("stock_quantity").isNull(),
            F.lit("stock_quantity IS NULL")
        ).otherwise(F.lit("stock_quantity < 0"))
    )
)

inventory_silver = (
    inventory_deduplicated
    .filter(
        F.col("stock_quantity").isNotNull() &
        (F.col("stock_quantity") >= 0)
    )
    .withColumn("_processed_at", F.current_timestamp())
)

(
    inventory_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{silver}.inventory")
)

write_quarantine(
    inventory_invalid,
    "inventory_quarantine",
    "inventory_raw"
)

print("Inventory Bronze :", inventory.count())
print("Inventory après déduplication :", inventory_deduplicated.count())
print("Inventory Silver :", inventory_silver.count())
print("Inventory invalides :", inventory_invalid.count())


# COMMAND ----------

# CONTRÔLE DES VOLUMES SILVER

# MAGIC %sql
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS total_rows
# MAGIC FROM ecommerce_platform.silver.customers
# MAGIC UNION ALL
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.products
# MAGIC UNION ALL
# MAGIC SELECT 'orders', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.orders
# MAGIC UNION ALL
# MAGIC SELECT 'order_items', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.order_items
# MAGIC UNION ALL
# MAGIC SELECT 'payments', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.payments
# MAGIC UNION ALL
# MAGIC SELECT 'inventory', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.inventory;


# COMMAND ----------

# CONTRÔLE DES RELATIONS ENTRE TABLES

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS orders_without_customer
# MAGIC FROM ecommerce_platform.silver.orders o
# MAGIC LEFT JOIN ecommerce_platform.silver.customers c
# MAGIC   ON o.customer_id = c.customer_id
# MAGIC WHERE c.customer_id IS NULL;


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS items_without_order
# MAGIC FROM ecommerce_platform.silver.order_items i
# MAGIC LEFT JOIN ecommerce_platform.silver.orders o
# MAGIC   ON i.order_id = o.order_id
# MAGIC WHERE o.order_id IS NULL;


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS items_without_product
# MAGIC FROM ecommerce_platform.silver.order_items i
# MAGIC LEFT JOIN ecommerce_platform.silver.products p
# MAGIC   ON i.product_id = p.product_id
# MAGIC WHERE p.product_id IS NULL;


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS payments_without_order
# MAGIC FROM ecommerce_platform.silver.payments p
# MAGIC LEFT JOIN ecommerce_platform.silver.orders o
# MAGIC   ON p.order_id = o.order_id
# MAGIC WHERE o.order_id IS NULL;


# COMMAND ----------

# CONTRÔLE DES REJETS ET DE LEUR TRAÇABILITÉ

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'products' AS table_name,
# MAGIC   COUNT(*) AS total_rejections,
# MAGIC   COUNT(DISTINCT execution_id) AS executions,
# MAGIC   SUM(CASE WHEN rejection_reason IS NULL THEN 1 ELSE 0 END) AS missing_reason,
# MAGIC   SUM(CASE WHEN rejected_at IS NULL THEN 1 ELSE 0 END) AS missing_rejected_at,
# MAGIC   SUM(CASE WHEN rejected_from IS NULL THEN 1 ELSE 0 END) AS missing_source
# MAGIC FROM ecommerce_platform.silver.products_quarantine
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'order_items',
# MAGIC   COUNT(*),
# MAGIC   COUNT(DISTINCT execution_id),
# MAGIC   SUM(CASE WHEN rejection_reason IS NULL THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN rejected_at IS NULL THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN rejected_from IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM ecommerce_platform.silver.order_items_quarantine
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'payments',
# MAGIC   COUNT(*),
# MAGIC   COUNT(DISTINCT execution_id),
# MAGIC   SUM(CASE WHEN rejection_reason IS NULL THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN rejected_at IS NULL THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN rejected_from IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM ecommerce_platform.silver.payments_quarantine
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'inventory',
# MAGIC   COUNT(*),
# MAGIC   COUNT(DISTINCT execution_id),
# MAGIC   SUM(CASE WHEN rejection_reason IS NULL THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN rejected_at IS NULL THEN 1 ELSE 0 END),
# MAGIC   SUM(CASE WHEN rejected_from IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM ecommerce_platform.silver.inventory_quarantine;


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_lines,
# MAGIC   COUNT(DISTINCT order_item_id) AS unique_lines,
# MAGIC   SUM(CASE WHEN discount_rate IS NULL THEN 1 ELSE 0 END) AS missing_discounts,
# MAGIC   SUM(CASE WHEN discount_missing = TRUE THEN 1 ELSE 0 END) AS flagged_missing_discounts,
# MAGIC   SUM(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END) AS invalid_quantities
# MAGIC FROM ecommerce_platform.silver.order_items;
