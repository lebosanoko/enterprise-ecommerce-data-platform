# Databricks notebook source

from pyspark.sql import functions as F

# Tables à contrôler
fact_sales = spark.table("ecommerce_platform.gold.fact_sales")
orders = spark.table("ecommerce_platform.silver.orders")
order_items = spark.table("ecommerce_platform.silver.order_items")

# Contrôle 1 : unicité des lignes Gold
total_lines = fact_sales.count()
unique_lines = fact_sales.select("order_item_id").distinct().count()

# Contrôle 2 : absence de quantités invalides dans Silver
invalid_quantities = order_items.filter(
    F.col("quantity").isNull() | (F.col("quantity") <= 0)
).count()

# Contrôle 3 : unicité des commandes Silver
total_orders = orders.count()
unique_orders = orders.select("order_id").distinct().count()

# Résultats
print("=== DATA QUALITY CHECKS ===")
print("Total lignes Gold :", total_lines)
print("Lignes Gold uniques :", unique_lines)
print("Quantités invalides :", invalid_quantities)
print("Total commandes Silver :", total_orders)
print("Commandes Silver uniques :", unique_orders)


# COMMAND ----------


from pyspark.sql import functions as F

# Charger la table Gold
fact_sales = spark.table("ecommerce_platform.gold.fact_sales")

# Calculer les indicateurs financiers
financial_checks = fact_sales.agg(
    F.round(F.sum("gross_amount"), 2).alias("gross_revenue"),
    F.round(F.sum("discount_amount"), 2).alias("total_discounts"),
    F.round(F.sum("net_amount"), 2).alias("net_revenue"),
    F.round(F.sum("estimated_cost"), 2).alias("estimated_cost"),
    F.round(F.sum("gross_margin"), 2).alias("gross_margin")
)

financial_checks.show(truncate=False)

# Vérifier la cohérence financière
check = fact_sales.filter(
    F.abs(
        F.col("net_amount") -
        (F.col("gross_amount") - F.col("discount_amount"))
    ) > 0.02
).count()

print("Lignes avec incohérence financière :", check)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)
from datetime import datetime
import uuid

# Identifiant commun aux six contrôles
execution_id = str(uuid.uuid4())
checked_at = datetime.now()

# Chargement des tables
fact = spark.table("ecommerce_platform.gold.fact_sales")
items = spark.table("ecommerce_platform.silver.order_items")
orders = spark.table("ecommerce_platform.silver.orders")

# Calcul des résultats
total_gold = fact.count()
unique_gold = fact.select("order_item_id").distinct().count()

invalid_qty = items.filter(
    F.col("quantity").isNull() | (F.col("quantity") <= 0)
).count()

total_orders = orders.count()
unique_orders = orders.select("order_id").distinct().count()

financial_errors = fact.filter(
    F.abs(
        F.col("net_amount") -
        (F.col("gross_amount") - F.col("discount_amount"))
    ) > 0.02
).count()

margin_errors = fact.filter(
    F.abs(
        F.col("gross_margin") -
        (F.col("net_amount") - F.col("estimated_cost"))
    ) > 0.02
).count()

missing_flags = items.filter(
    F.col("discount_rate").isNull() &
    (~F.coalesce(F.col("discount_missing"), F.lit(False)))
).count()

# Définition des six contrôles : valeur observée, valeur attendue
checks = [
    ("gold_unique_order_items", total_gold - unique_gold, 0),
    ("silver_valid_quantities", invalid_qty, 0),
    ("silver_unique_orders", total_orders - unique_orders, 0),
    ("gold_financial_consistency", financial_errors, 0),
    ("gold_margin_consistency", margin_errors, 0),
    ("silver_missing_discount_flags", missing_flags, 0)
]

# Préparation des résultats détaillés
results = []
for check_name, observed, expected in checks:
    status = "SUCCESS" if observed == expected else "FAILED"
    error_message = (
        None if status == "SUCCESS"
        else f"Valeur observée : {observed}, attendue : {expected}"
    )
    results.append((
        execution_id,
        check_name,
        status,
        str(observed),
        str(expected),
        error_message,
        checked_at
    ))

# Schéma de la table des résultats
results_schema = StructType([
    StructField("execution_id", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("observed_value", StringType(), False),
    StructField("expected_value", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("checked_at", TimestampType(), False)
])

# Créer la table si elle n'existe pas, sans écraser l'historique
results_table = "ecommerce_platform.gold.data_quality_check_results"
empty_results = spark.createDataFrame([], results_schema)
empty_results.write.format("delta").mode("ignore").saveAsTable(results_table)

# Ajouter les six résultats de cette exécution
results_df = spark.createDataFrame(results, results_schema)
results_df.write.format("delta").mode("append").saveAsTable(results_table)

# Afficher les résultats enregistrés
results_df.orderBy("check_name").show(truncate=False)

# Bloquer le notebook si au moins un contrôle échoue
failed_checks = [result for result in results if result[2] == "FAILED"]
if failed_checks:
    raise RuntimeError(
        f"{len(failed_checks)} contrôle(s) qualité en échec. "
        f"Execution ID: {execution_id}"
    )

print("================================")
print("DATA QUALITY : ALL CHECKS PASSED")
print("================================")
print("6 contrôles bloquants réussis.")



# COMMAND ----------


from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType,
    LongType, DoubleType
)

# Schéma de la table de monitoring
schema = StructType([
    StructField("execution_id", StringType(), False),
    StructField("task_name", StringType(), False),
    StructField("execution_status", StringType(), False),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),
    StructField("rows_processed", LongType(), True),
    StructField("error_message", StringType(), True)
])

# Création de la table Gold
empty_df = spark.createDataFrame([], schema)

empty_df.write \
    .mode("ignore") \
    .saveAsTable("ecommerce_platform.gold.pipeline_execution_log")

print("Monitoring table created successfully.")


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime
import uuid

# Réutiliser l'identifiant commun aux six contrôles qualité
# execution_id est défini dans la cellule précédente.

# Informations sur le contrôle qualité
start_time = datetime.now()

# Recalcul du volume Gold
rows_processed = spark.table(
    "ecommerce_platform.gold.fact_sales"
).count()

# Statut : cette cellule ne s'exécute que si les contrôles précédents ont réussi
execution_status = "SUCCESS"
error_message = None

end_time = datetime.now()
duration_seconds = (end_time - start_time).total_seconds()

# Préparer les informations à enregistrer
log_data = [(
    execution_id,
    "04_Data_Quality_Checks",
    execution_status,
    start_time,
    end_time,
    float(duration_seconds),
    int(rows_processed),
    error_message
)]

log_schema = StructType([
    StructField("execution_id", StringType(), False),
    StructField("task_name", StringType(), False),
    StructField("execution_status", StringType(), False),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),
    StructField("rows_processed", LongType(), True),
    StructField("error_message", StringType(), True)
])

log_df = spark.createDataFrame(log_data, log_schema)

# Ajouter une ligne sans écraser l'historique
log_df.write.mode("append").saveAsTable(
    "ecommerce_platform.gold.pipeline_execution_log"
)

print("Monitoring log saved successfully.")
print("Execution ID:", execution_id)
print("Status:", execution_status)
print("Rows processed:", rows_processed)


# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     task_name,
# MAGIC     execution_status,
# MAGIC     COUNT(*) AS total_executions,
# MAGIC     MAX(start_time) AS last_execution
# MAGIC FROM ecommerce_platform.gold.pipeline_execution_log
# MAGIC GROUP BY task_name, execution_status
# MAGIC ORDER BY last_execution DESC;
# MAGIC

# COMMAND ----------


from pyspark.sql import functions as F
from datetime import datetime
import uuid

# Identifiant commun à cette mesure
execution_id = str(uuid.uuid4())
start_time = datetime.now()

# Mesurer les volumes
tables_to_check = {
    "BRONZE": "ecommerce_platform.bronze.orders_raw",
    "SILVER": "ecommerce_platform.silver.orders",
    "GOLD": "ecommerce_platform.gold.fact_sales"
}

for layer, table_name in tables_to_check.items():
    count_rows = spark.table(table_name).count()

    print(f"{layer} | {table_name} | {count_rows} lignes")


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     task_name,
# MAGIC     execution_status,
# MAGIC     rows_processed,
# MAGIC     start_time
# MAGIC FROM ecommerce_platform.gold.pipeline_execution_log
# MAGIC ORDER BY start_time DESC;

# COMMAND ----------


from datetime import datetime
import uuid

from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType,
    LongType, DoubleType
)

execution_id = str(uuid.uuid4())
now = datetime.now()

tables_to_check = {
    "VOLUME_BRONZE": "ecommerce_platform.bronze.orders_raw",
    "VOLUME_SILVER": "ecommerce_platform.silver.orders",
    "VOLUME_GOLD": "ecommerce_platform.gold.fact_sales"
}

schema = StructType([
    StructField("execution_id", StringType(), False),
    StructField("task_name", StringType(), False),
    StructField("execution_status", StringType(), False),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),
    StructField("rows_processed", LongType(), True),
    StructField("error_message", StringType(), True)
])

for task_name, table_name in tables_to_check.items():

    rows_processed = spark.table(table_name).count()

    log_data = [(
        execution_id,
        task_name,
        "SUCCESS",
        now,
        now,
        0.0,
        int(rows_processed),
        None
    )]

    log_df = spark.createDataFrame(log_data, schema)

    log_df.write.mode("append").saveAsTable(
        "ecommerce_platform.gold.pipeline_execution_log"
    )

    print(f"{task_name}: {rows_processed} lignes enregistrées")

print("VOLUME MONITORING COMPLETED")


# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     task_name,
# MAGIC     execution_status,
# MAGIC     rows_processed,
# MAGIC     start_time
# MAGIC FROM ecommerce_platform.gold.pipeline_execution_log
# MAGIC ORDER BY start_time DESC;
# MAGIC