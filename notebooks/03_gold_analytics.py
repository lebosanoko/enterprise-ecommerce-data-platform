# Databricks notebook source
# Configuration Gold

catalog = "ecommerce_platform"
silver = f"{catalog}.silver"
gold = f"{catalog}.gold"

# Création du schéma Gold
spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {gold}
""")

print("Schéma Gold créé avec succès.")

# COMMAND ----------

# MAGIC %sql SHOW TABLES IN ecommerce_platform.silver;

# COMMAND ----------

for table in ["orders", "order_items", "products"]:
    print(f"\n===== {table.upper()} =====")
    spark.table(f"ecommerce_platform.silver.{table}").printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

# 1. Charger les tables Silver
orders = spark.table("ecommerce_platform.silver.orders")
items = spark.table("ecommerce_platform.silver.order_items")
products = spark.table("ecommerce_platform.silver.products")

# 2. Sélectionner les colonnes utiles des commandes
orders_selected = orders.select(
    "order_id",
    "customer_id",
    "order_date",
    "order_status",
    "sales_channel",
    "shipping_city",
    "shipping_cost"
)

# 3. Sélectionner les colonnes utiles des lignes de commande
items_selected = items.select(
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount_rate",
    "line_total"
)

# 4. Sélectionner les informations produits
products_selected = products.select(
    "product_id",
    "product_name",
    "category",
    "brand",
    "unit_cost"
)

# 5. Joindre les trois tables
sales = (
    items_selected
    .join(orders_selected, on="order_id", how="inner")
    .join(products_selected, on="product_id", how="inner")
)

# 6. Calculer les indicateurs financiers
sales = (
    sales
    .withColumn(
        "gross_amount",
        F.round(F.col("quantity") * F.col("unit_price"), 2)
    )
    .withColumn(
        "discount_amount",
        F.round(
            F.col("quantity") *
            F.col("unit_price") *
            F.col("discount_rate"),
            2
        )
    )
    .withColumn(
        "net_amount",
        F.round(
            F.col("quantity") *
            F.col("unit_price") *
            (1 - F.col("discount_rate")),
            2
        )
    )
    .withColumn(
        "estimated_cost",
        F.round(F.col("quantity") * F.col("unit_cost"), 2)
    )
    .withColumn(
        "gross_margin",
        F.round(F.col("net_amount") - F.col("estimated_cost"), 2)
    )
    .withColumn(
        "line_total_difference",
        F.round(F.col("net_amount") - F.col("line_total"), 2)
    )
    .withColumn(
        "_created_at",
        F.current_timestamp()
    )
)

# 7. Enregistrer la table Gold
(
    sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_platform.gold.fact_sales")
)

print("Table Gold fact_sales créée.")
print("Nombre de lignes :", sales.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_sales_lines,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC     ROUND(SUM(gross_amount), 2) AS total_gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS total_net_revenue,
# MAGIC     ROUND(SUM(gross_margin), 2) AS total_gross_margin
# MAGIC FROM ecommerce_platform.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN ABS(line_total_difference) > 0.02 THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS inconsistent_lines
# MAGIC FROM ecommerce_platform.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS orders_without_items
# MAGIC FROM ecommerce_platform.silver.orders o
# MAGIC LEFT JOIN ecommerce_platform.silver.order_items i
# MAGIC     ON o.order_id = i.order_id
# MAGIC WHERE i.order_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS items_without_product
# MAGIC FROM ecommerce_platform.silver.order_items i
# MAGIC LEFT JOIN ecommerce_platform.silver.products p
# MAGIC     ON i.product_id = p.product_id
# MAGIC WHERE p.product_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_item_id,
# MAGIC     order_id,
# MAGIC     quantity,
# MAGIC     unit_price,
# MAGIC     discount_rate,
# MAGIC     line_total,
# MAGIC     net_amount,
# MAGIC     line_total_difference
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE ABS(line_total_difference) > 0.02
# MAGIC ORDER BY ABS(line_total_difference) DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     i.product_id,
# MAGIC     COUNT(*) AS affected_lines
# MAGIC FROM ecommerce_platform.silver.order_items i
# MAGIC LEFT JOIN ecommerce_platform.silver.products p
# MAGIC     ON i.product_id = p.product_id
# MAGIC WHERE p.product_id IS NULL
# MAGIC GROUP BY i.product_id
# MAGIC ORDER BY affected_lines DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     q.product_id,
# MAGIC     q.unit_cost,
# MAGIC     COUNT(i.order_item_id) AS affected_lines
# MAGIC FROM ecommerce_platform.silver.products_quarantine q
# MAGIC LEFT JOIN ecommerce_platform.silver.order_items i
# MAGIC     ON q.product_id = i.product_id
# MAGIC GROUP BY q.product_id, q.unit_cost
# MAGIC ORDER BY affected_lines DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     o.order_id,
# MAGIC     COUNT(i.order_id) AS item_count,
# MAGIC     COUNT(f.order_id) AS matched_sales_lines
# MAGIC FROM ecommerce_platform.silver.orders o
# MAGIC LEFT JOIN ecommerce_platform.silver.order_items i
# MAGIC     ON o.order_id = i.order_id
# MAGIC LEFT JOIN ecommerce_platform.gold.fact_sales f
# MAGIC     ON i.order_item_id = f.order_item_id
# MAGIC GROUP BY o.order_id
# MAGIC HAVING COUNT(i.order_id) = 0
# MAGIC     OR COUNT(f.order_id) = 0
# MAGIC ORDER BY o.order_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_item_id,
# MAGIC     quantity,
# MAGIC     unit_price,
# MAGIC     discount_rate,
# MAGIC     line_total,
# MAGIC     ROUND(
# MAGIC         quantity * unit_price * (1 - discount_rate),
# MAGIC         2
# MAGIC     ) AS recalculated_amount
# MAGIC FROM ecommerce_platform.bronze.order_items_raw
# MAGIC WHERE order_item_id IN (
# MAGIC     933647,
# MAGIC     912287,
# MAGIC     932731,
# MAGIC     908350,
# MAGIC     914346
# MAGIC );

# COMMAND ----------

F.coalesce(F.col("discount_rate"), F.lit(0))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_missing_discount,
# MAGIC     COUNT(DISTINCT order_item_id) AS affected_order_items
# MAGIC FROM ecommerce_platform.bronze.order_items_raw
# MAGIC WHERE discount_rate IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS missing_discount_lines,
# MAGIC     COUNT(DISTINCT order_id) AS affected_orders
# MAGIC FROM ecommerce_platform.silver.order_items
# MAGIC WHERE discount_rate = 0;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     s.order_item_id,
# MAGIC     s.order_id,
# MAGIC     s.quantity,
# MAGIC     s.unit_price,
# MAGIC     b.discount_rate AS bronze_discount_rate,
# MAGIC     s.discount_rate AS silver_discount_rate,
# MAGIC     s.line_total
# MAGIC FROM ecommerce_platform.silver.order_items s
# MAGIC INNER JOIN ecommerce_platform.bronze.order_items_raw b
# MAGIC     ON s.order_item_id = b.order_item_id
# MAGIC WHERE b.discount_rate IS NULL
# MAGIC ORDER BY s.order_item_id;

# COMMAND ----------

from pyspark.sql.functions import col, lit, coalesce

items = items.withColumn(
    "discount_rate",
    coalesce(col("discount_rate"), lit(0))
)

# COMMAND ----------

from pyspark.sql.functions import col

# Charger les tables Silver
orders = spark.table("ecommerce_platform.silver.orders")
items = spark.table("ecommerce_platform.silver.order_items")
products = spark.table("ecommerce_platform.silver.products")

# Identifier les lignes sans produit valide
unmatched_items = (
    items.alias("i")
    .join(
        products.select("product_id").alias("p"),
        col("i.product_id") == col("p.product_id"),
        "left_anti"
    )
)

print("Total des lignes Silver :", items.count())
print("Lignes sans produit valide :", unmatched_items.count())
print(
    "Lignes avec produit valide :",
    items.count() - unmatched_items.count()
)

# COMMAND ----------

from pyspark.sql.functions import col, lit, current_timestamp

# Récupérer les informations des commandes
orders_selected = orders.select(
    "order_id",
    "customer_id",
    "order_date",
    "order_status",
    "sales_channel",
    "shipping_city"
)

# Construire la table des ventes sans produit valide
sales_quarantine = (
    unmatched_items.alias("i")
    .join(
        orders_selected.alias("o"),
        on="order_id",
        how="left"
    )
    .withColumn(
        "data_quality_issue",
        lit("PRODUCT_NOT_AVAILABLE_OR_INVALID_COST")
    )
    .withColumn(
        "_created_at",
        current_timestamp()
    )
)

# Enregistrer la quarantaine Gold
sales_quarantine.write.mode("overwrite").saveAsTable(
    "ecommerce_platform.gold.sales_quarantine"
)

print("Lignes en quarantaine Gold :", sales_quarantine.count())

# COMMAND ----------


from pyspark.sql.functions import (
    col, round, current_timestamp
)

# 1. Charger les tables Silver
orders = spark.table("ecommerce_platform.silver.orders")
items = spark.table("ecommerce_platform.silver.order_items")
products = spark.table("ecommerce_platform.silver.products")

# 2. Sélectionner les colonnes utiles
orders_selected = orders.select(
    "order_id",
    "customer_id",
    "order_date",
    "order_status",
    "sales_channel",
    "shipping_city",
    "shipping_cost"
)

items_selected = items.select(
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount_rate",
    "discount_missing",
    "line_total"
)

products_selected = products.select(
    "product_id",
    "product_name",
    "category",
    "brand",
    "unit_cost"
)

# 3. Identifier les lignes avec remise inconnue
missing_discount_items = items.filter(
    col("discount_rate").isNull()
)

print(
    "Lignes avec remise inconnue :",
    missing_discount_items.count()
)

# 4. Construire les ventes avec produit valide
# et remise connue
fact_sales = (
    items_selected
    .filter(col("discount_rate").isNotNull())
    .join(
        orders_selected,
        on="order_id",
        how="inner"
    )
    .join(
        products_selected,
        on="product_id",
        how="inner"
    )
    .withColumn(
        "gross_amount",
        round(col("quantity") * col("unit_price"), 2)
    )
    .withColumn(
        "discount_amount",
        round(
            col("quantity") * col("unit_price")
            * col("discount_rate"),
            2
        )
    )
    .withColumn(
        "net_amount",
        round(
            col("quantity") * col("unit_price")
            * (1 - col("discount_rate")),
            2
        )
    )
    .withColumn(
        "estimated_cost",
        round(col("quantity") * col("unit_cost"), 2)
    )
    .withColumn(
        "gross_margin",
        round(col("net_amount") - col("estimated_cost"), 2)
    )
    .withColumn(
        "_created_at",
        current_timestamp()
    )
)

# 5. Enregistrer Gold avec remplacement du schéma
fact_sales.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_platform.gold.fact_sales")

# 6. Vérification
fact_gold = spark.table("ecommerce_platform.gold.fact_sales")

print("--------------------------------")
print("GOLD FACT SALES RECONSTRUITE")
print("--------------------------------")
print("Nombre de lignes :", fact_gold.count())
print(
    "Remises inconnues dans Silver :",
    missing_discount_items.count()
)
print(
    "Lignes en quarantaine produits :",
    spark.table("ecommerce_platform.gold.sales_quarantine").count()
)

display(fact_gold.limit(10))


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     COUNT(DISTINCT order_item_id) AS unique_lines,
# MAGIC     SUM(gross_amount) AS gross_revenue,
# MAGIC     SUM(discount_amount) AS total_discounts,
# MAGIC     SUM(net_amount) AS net_revenue,
# MAGIC     SUM(estimated_cost) AS total_estimated_cost,
# MAGIC     SUM(gross_margin) AS total_gross_margin,
# MAGIC     SUM(
# MAGIC         CASE WHEN discount_rate IS NULL THEN 1 ELSE 0 END
# MAGIC     ) AS missing_discounts
# MAGIC FROM ecommerce_platform.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN ABS(net_amount - line_total) > 0.02
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS lines_with_difference,
# MAGIC     ROUND(
# MAGIC         MAX(ABS(net_amount - line_total)), 2
# MAGIC     ) AS max_difference,
# MAGIC     ROUND(
# MAGIC         AVG(ABS(net_amount - line_total)), 4
# MAGIC     ) AS average_difference
# MAGIC FROM ecommerce_platform.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_status,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC GROUP BY order_status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT order_id) AS delivered_orders,
# MAGIC     COUNT(*) AS delivered_lines,
# MAGIC     ROUND(SUM(gross_amount), 2) AS gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS delivered_net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE order_status = 'delivered';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_platform.gold.kpi_sales_by_status AS
# MAGIC SELECT
# MAGIC     order_status,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     ROUND(SUM(gross_amount), 2) AS gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC GROUP BY order_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_platform.gold.kpi_sales_by_status
# MAGIC ORDER BY net_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_platform.gold.kpi_monthly_sales AS
# MAGIC SELECT
# MAGIC     DATE_FORMAT(order_date, 'yyyy-MM') AS sales_month,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     ROUND(SUM(gross_amount), 2) AS gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin,
# MAGIC     ROUND(
# MAGIC         100 * SUM(gross_margin) / NULLIF(SUM(net_amount), 0),
# MAGIC         2
# MAGIC     ) AS margin_rate
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY DATE_FORMAT(order_date, 'yyyy-MM');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_platform.gold.kpi_monthly_sales
# MAGIC ORDER BY sales_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_platform.gold.kpi_sales_by_category AS
# MAGIC SELECT
# MAGIC     category,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     COUNT(DISTINCT product_id) AS total_products,
# MAGIC     SUM(quantity) AS total_quantity,
# MAGIC     ROUND(SUM(gross_amount), 2) AS gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin,
# MAGIC     ROUND(
# MAGIC         100 * SUM(gross_margin) / NULLIF(SUM(net_amount), 0),
# MAGIC         2
# MAGIC     ) AS margin_rate
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY category;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_platform.gold.kpi_sales_by_category
# MAGIC ORDER BY net_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_platform.gold.kpi_sales_by_channel AS
# MAGIC SELECT
# MAGIC     sales_channel,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     ROUND(SUM(gross_amount), 2) AS gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin,
# MAGIC     ROUND(
# MAGIC         100 * SUM(gross_margin) / NULLIF(SUM(net_amount), 0),
# MAGIC         2
# MAGIC     ) AS margin_rate
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY sales_channel;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_platform.gold.kpi_sales_by_channel
# MAGIC ORDER BY net_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_platform.gold.kpi_customer_performance AS
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     COUNT(*) AS total_lines,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin,
# MAGIC     ROUND(
# MAGIC         100 * SUM(gross_margin) / NULLIF(SUM(net_amount), 0),
# MAGIC         2
# MAGIC     ) AS margin_rate
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_platform.gold.kpi_customer_performance
# MAGIC ORDER BY net_revenue DESC
# MAGIC LIMIT 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_platform.gold.kpi_product_performance AS
# MAGIC SELECT
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     brand,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     SUM(quantity) AS total_quantity,
# MAGIC     ROUND(SUM(gross_amount), 2) AS gross_revenue,
# MAGIC     ROUND(SUM(discount_amount), 2) AS total_discounts,
# MAGIC     ROUND(SUM(net_amount), 2) AS net_revenue,
# MAGIC     ROUND(SUM(estimated_cost), 2) AS estimated_cost,
# MAGIC     ROUND(SUM(gross_margin), 2) AS gross_margin,
# MAGIC     ROUND(
# MAGIC         100 * SUM(gross_margin) / NULLIF(SUM(net_amount), 0),
# MAGIC         2
# MAGIC     ) AS margin_rate
# MAGIC FROM ecommerce_platform.gold.fact_sales
# MAGIC WHERE order_status = 'delivered'
# MAGIC GROUP BY
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     brand;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_platform.gold.kpi_product_performance
# MAGIC ORDER BY net_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.silver.order_items) AS silver_lines,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.gold.fact_sales) AS gold_fact_lines,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.gold.sales_quarantine) AS quarantined_product_lines,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.silver.order_items
# MAGIC      WHERE discount_rate IS NULL) AS missing_discount_lines,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.silver.orders o
# MAGIC      LEFT ANTI JOIN ecommerce_platform.silver.order_items i
# MAGIC      ON o.order_id = i.order_id) AS orders_without_items;

# COMMAND ----------

from pyspark.sql.functions import lit, current_timestamp

items = spark.table("ecommerce_platform.silver.order_items")

missing_discount = (
    items
    .filter("discount_rate IS NULL")
    .withColumn(
        "data_quality_issue",
        lit("MISSING_DISCOUNT_RATE")
    )
    .withColumn("_created_at", current_timestamp())
)

missing_discount.write \
    .mode("overwrite") \
    .saveAsTable(
        "ecommerce_platform.gold.discount_quarantine"
    )

print(
    "Lignes en quarantaine :",
    spark.table(
        "ecommerce_platform.gold.discount_quarantine"
    ).count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.gold.fact_sales)
# MAGIC         AS fact_sales_lines,
# MAGIC
# MAGIC     (SELECT COUNT(DISTINCT order_item_id)
# MAGIC      FROM ecommerce_platform.gold.fact_sales)
# MAGIC         AS unique_fact_lines,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.gold.sales_quarantine)
# MAGIC         AS invalid_product_lines,
# MAGIC
# MAGIC     (SELECT COUNT(DISTINCT order_item_id)
# MAGIC      FROM ecommerce_platform.gold.sales_quarantine)
# MAGIC         AS unique_invalid_product_lines,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM ecommerce_platform.gold.discount_quarantine)
# MAGIC         AS missing_discount_lines,
# MAGIC
# MAGIC     (SELECT COUNT(DISTINCT order_item_id)
# MAGIC      FROM ecommerce_platform.gold.discount_quarantine)
# MAGIC         AS unique_missing_discount_lines;