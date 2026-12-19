# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

catalog = "ecommerce_platform"
bronze = f"{catalog}.bronze"
silver = f"{catalog}.silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver}")

print("Schéma Silver prêt.")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Lire les commandes Bronze
orders = spark.table("ecommerce_platform.bronze.orders_raw")

# 2. Définir la règle de déduplication
window = Window.partitionBy("order_id").orderBy(
    F.col("_ingested_at").desc()
)

# 3. Conserver une seule ligne par commande
orders_silver = (
    orders
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# 4. Ajouter les informations de transformation
orders_silver = orders_silver.withColumn(
    "_processed_at", F.current_timestamp()
)

# 5. Enregistrer dans Silver
(
    orders_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.orders")
)

# 6. Contrôler le résultat
print("Nombre de commandes Bronze :", orders.count())
print("Nombre de commandes Silver :", orders_silver.count())
print(
    "Nombre de doublons supprimés :",
    orders.count() - orders_silver.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders
# MAGIC FROM ecommerce_platform.silver.orders;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Charger les clients Bronze
customers = spark.table(
    "ecommerce_platform.bronze.customers_raw"
)

# 2. Dédupliquer par customer_id
window = Window.partitionBy("customer_id").orderBy(
    F.col("_ingested_at").desc()
)

customers_silver = (
    customers
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# 3. Nettoyer les champs texte
customers_silver = (
    customers_silver
    .withColumn("city", F.trim(F.col("city")))
    .withColumn(
        "city",
        F.when(
            F.col("city").isNull() | (F.col("city") == ""),
            "UNKNOWN"
        ).otherwise(F.col("city"))
    )
)

# 4. Ajouter la date de traitement
customers_silver = customers_silver.withColumn(
    "_processed_at", F.current_timestamp()
)

# 5. Enregistrer dans Silver
(
    customers_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.customers")
)

# 6. Contrôler
print("Clients Bronze :", customers.count())
print("Clients Silver :", customers_silver.count())

print(
    "Villes inconnues :",
    customers_silver.filter(F.col("city") == "UNKNOWN").count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_customers,
# MAGIC     COUNT(DISTINCT customer_id) AS unique_customers,
# MAGIC     SUM(CASE WHEN city = 'UNKNOWN' THEN 1 ELSE 0 END)
# MAGIC         AS unknown_cities
# MAGIC FROM ecommerce_platform.silver.customers;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Charger les produits Bronze
products = spark.table(
    "ecommerce_platform.bronze.products_raw"
)

# 2. Dédupliquer par product_id
window = Window.partitionBy("product_id").orderBy(
    F.col("_ingested_at").desc()
)

products_deduplicated = (
    products
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# 3. Nettoyer les catégories manquantes
products_clean = (
    products_deduplicated
    .withColumn("category", F.trim(F.col("category")))
    .withColumn(
        "category",
        F.when(
            F.col("category").isNull() |
            (F.col("category") == ""),
            "UNKNOWN"
        ).otherwise(F.col("category"))
    )
)

# 4. Identifier les coûts invalides
products_invalid = products_clean.filter(
    F.col("unit_cost").isNull() |
    (F.col("unit_cost") < 0)
)

# 5. Conserver uniquement les produits valides
products_silver = products_clean.filter(
    F.col("unit_cost").isNotNull() &
    (F.col("unit_cost") >= 0)
)

# 6. Ajouter la date de traitement
products_silver = products_silver.withColumn(
    "_processed_at", F.current_timestamp()
)

# 7. Enregistrer les tables
(
    products_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.products")
)

(
    products_invalid.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.products_quarantine")
)

# 8. Contrôles
print("Produits Bronze :", products.count())
print("Produits Silver :", products_silver.count())
print("Produits en quarantaine :", products_invalid.count())
print(
    "Catégories UNKNOWN :",
    products_silver.filter(F.col("category") == "UNKNOWN").count()
)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Charger les lignes de commande
items = spark.table(
    "ecommerce_platform.bronze.order_items_raw"
)

# 2. Dédupliquer
window = Window.partitionBy("order_item_id").orderBy(
    F.col("_ingested_at").desc()
)

items_deduplicated = (
    items
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# 3. Traiter les remises manquantes
items_clean = items_deduplicated.withColumn(
    "discount_rate",
    F.coalesce(F.col("discount_rate"), F.lit(0))
)

# 4. Identifier les quantités invalides
items_invalid = items_clean.filter(
    F.col("quantity").isNull() |
    (F.col("quantity") <= 0)
)

# 5. Conserver les lignes valides
items_silver = items_clean.filter(
    F.col("quantity").isNotNull() &
    (F.col("quantity") > 0)
)

# 6. Ajouter la date de traitement
items_silver = items_silver.withColumn(
    "_processed_at", F.current_timestamp()
)

# 7. Enregistrer Silver
(
    items_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.order_items")
)

# 8. Enregistrer la quarantaine
(
    items_invalid.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.order_items_quarantine")
)

# 9. Contrôles
print("Lignes Bronze :", items.count())
print("Lignes Silver :", items_silver.count())
print("Lignes en quarantaine :", items_invalid.count())

print(
    "Remises à zéro :",
    items_silver.filter(F.col("discount_rate") == 0).count()
)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Charger les paiements Bronze
payments = spark.table(
    "ecommerce_platform.bronze.payments_raw"
)

# 2. Dédupliquer par payment_id
window = Window.partitionBy("payment_id").orderBy(
    F.col("_ingested_at").desc()
)

payments_deduplicated = (
    payments
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# 3. Identifier les montants invalides
payments_invalid = payments_deduplicated.filter(
    F.col("amount").isNull() |
    (F.col("amount") < 0)
)

# 4. Conserver les paiements valides
payments_silver = payments_deduplicated.filter(
    F.col("amount").isNotNull() &
    (F.col("amount") >= 0)
)

# 5. Ajouter la date de traitement
payments_silver = payments_silver.withColumn(
    "_processed_at", F.current_timestamp()
)

# 6. Enregistrer Silver
(
    payments_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.payments")
)

# 7. Enregistrer la quarantaine
(
    payments_invalid.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.payments_quarantine")
)

# 8. Contrôles
print("Paiements Bronze :", payments.count())
print("Paiements Silver :", payments_silver.count())
print("Paiements en quarantaine :", payments_invalid.count())
print(
    "Montants négatifs restants :",
    payments_silver.filter(F.col("amount") < 0).count()
)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Charger les stocks Bronze
inventory = spark.table(
    "ecommerce_platform.bronze.inventory_raw"
)

# 2. Dédupliquer avec la clé métier
# Un stock est identifié par produit, entrepôt et date
window = Window.partitionBy(
    "product_id",
    "warehouse_id",
    "snapshot_date"
).orderBy(
    F.col("_ingested_at").desc()
)

inventory_deduplicated = (
    inventory
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

# 3. Identifier les stocks invalides
inventory_invalid = inventory_deduplicated.filter(
    F.col("stock_quantity").isNull() |
    (F.col("stock_quantity") < 0)
)

# 4. Conserver les stocks valides
inventory_silver = inventory_deduplicated.filter(
    F.col("stock_quantity").isNotNull() &
    (F.col("stock_quantity") >= 0)
)

# 5. Ajouter la date de traitement
inventory_silver = inventory_silver.withColumn(
    "_processed_at", F.current_timestamp()
)

# 6. Enregistrer Silver
(
    inventory_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.inventory")
)

# 7. Enregistrer la quarantaine
(
    inventory_invalid.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.silver.inventory_quarantine")
)

# 8. Contrôles
print("Stocks Bronze :", inventory.count())
print("Stocks après déduplication :", inventory_deduplicated.count())
print("Stocks Silver :", inventory_silver.count())
print("Stocks en quarantaine :", inventory_invalid.count())

print(
    "Stocks négatifs restants :",
    inventory_silver.filter(F.col("stock_quantity") < 0).count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS total_rows
# MAGIC FROM ecommerce_platform.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.products
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'orders', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.orders
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'order_items', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.order_items
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'payments', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.payments
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 'inventory', COUNT(*)
# MAGIC FROM ecommerce_platform.silver.inventory;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS orders_without_customer
# MAGIC FROM ecommerce_platform.silver.orders o
# MAGIC LEFT JOIN ecommerce_platform.silver.customers c
# MAGIC     ON o.customer_id = c.customer_id
# MAGIC WHERE c.customer_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS items_without_order
# MAGIC FROM ecommerce_platform.silver.order_items i
# MAGIC LEFT JOIN ecommerce_platform.silver.orders o
# MAGIC     ON i.order_id = o.order_id
# MAGIC WHERE o.order_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS items_without_product
# MAGIC FROM ecommerce_platform.silver.order_items i
# MAGIC LEFT JOIN ecommerce_platform.silver.products p
# MAGIC     ON i.product_id = p.product_id
# MAGIC WHERE p.product_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS payments_without_order
# MAGIC FROM ecommerce_platform.silver.payments p
# MAGIC LEFT JOIN ecommerce_platform.silver.orders o
# MAGIC     ON p.order_id = o.order_id
# MAGIC WHERE o.order_id IS NULL;

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

df = spark.table("ecommerce_platform.bronze.order_items_raw")

invalid_items = df.filter(
    col("quantity").isNull() | (col("quantity") <= 0)
)

valid_items = df.filter(
    col("quantity").isNotNull() & (col("quantity") > 0)
)

valid_items = valid_items.dropDuplicates(["order_item_id"])

silver_items = (
    valid_items
    .withColumn("discount_missing", col("discount_rate").isNull())
    .withColumn("_processed_at", current_timestamp())
)

invalid_items.write.mode("overwrite").saveAsTable(
    "ecommerce_platform.silver.order_items_quarantine"
)

silver_items.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(
    "ecommerce_platform.silver.order_items"
)

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

df = spark.table("ecommerce_platform.bronze.order_items_raw")

display(df.limit(10))

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

# 1. Charger les données Bronze
df = spark.table("ecommerce_platform.bronze.order_items_raw")

# 2. Séparer les lignes avec quantité invalide
invalid_items = df.filter(
    col("quantity").isNull() | (col("quantity") <= 0)
)

valid_items = df.filter(
    col("quantity").isNotNull() & (col("quantity") > 0)
)

# 3. Conserver les remises NULL
valid_items = valid_items.dropDuplicates(["order_item_id"])

# 4. Ajouter un indicateur de remise manquante
silver_items = (
    valid_items
    .withColumn("discount_missing", col("discount_rate").isNull())
    .withColumn("_processed_at", current_timestamp())
)

# 5. Enregistrer les lignes invalides en quarantaine
invalid_items.write.mode("overwrite").saveAsTable(
    "ecommerce_platform.silver.order_items_quarantine"
)

# 6. Enregistrer la table Silver corrigée
silver_items.write.option("mergeSchema", "true").mode("overwrite").saveAsTable(
    "ecommerce_platform.silver.order_items"
)

print("Transformation Silver terminée.")
print("Lignes Silver :", silver_items.count())
print("Lignes en quarantaine :", invalid_items.count())
print(
    "Remises manquantes :",
    silver_items.filter(col("discount_missing")).count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     COUNT(DISTINCT order_item_id) AS unique_lines,
# MAGIC     SUM(CASE WHEN discount_rate IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_discounts,
# MAGIC     SUM(CASE WHEN discount_missing = TRUE THEN 1 ELSE 0 END)
# MAGIC         AS flagged_missing_discounts,
# MAGIC     SUM(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END)
# MAGIC         AS invalid_quantities
# MAGIC FROM ecommerce_platform.silver.order_items;