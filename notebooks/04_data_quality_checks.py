# Databricks notebook source

from datetime import datetime
from time import perf_counter
import uuid

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType,
    LongType
)


# ============================================================
# 1. CONFIGURATION
# ============================================================

CATALOG = "ecommerce_platform"
GOLD_SCHEMA = f"{CATALOG}.gold"

QUALITY_TABLE = f"{GOLD_SCHEMA}.data_quality_check_results"
MONITORING_TABLE = f"{GOLD_SCHEMA}.pipeline_execution_log"

TASK_NAME = "04_Data_Quality_Checks"

execution_id = str(uuid.uuid4())
start_time = datetime.now()
timer = perf_counter()

execution_status = "FAILED"
error_message = None
rows_processed = 0
results = []


# ============================================================
# 2. SCHEMAS DE JOURNALISATION
# ============================================================

results_schema = StructType([
    StructField("execution_id", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("observed_value", StringType(), False),
    StructField("expected_value", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("checked_at", TimestampType(), False)
])

monitoring_schema = StructType([
    StructField("execution_id", StringType(), False),
    StructField("task_name", StringType(), False),
    StructField("execution_status", StringType(), False),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), False),
    StructField("duration_seconds", DoubleType(), False),
    StructField("rows_processed", LongType(), False),
    StructField("error_message", StringType(), True)
])


# ============================================================
# 3. INITIALISATION DES TABLES
# ============================================================

def ensure_delta_table(table_name, schema):
    empty_df = spark.createDataFrame([], schema)

    (
        empty_df.write
        .format("delta")
        .mode("ignore")
        .saveAsTable(table_name)
    )


# ============================================================
# 4. EXECUTION DES SIX CONTROLES QUALITE
# ============================================================

try:

    ensure_delta_table(QUALITY_TABLE, results_schema)
    ensure_delta_table(MONITORING_TABLE, monitoring_schema)

    fact = spark.table(f"{CATALOG}.gold.fact_sales")
    items = spark.table(f"{CATALOG}.silver.order_items")
    orders = spark.table(f"{CATALOG}.silver.orders")

    # Volumétrie Gold
    total_gold = fact.count()
    rows_processed = total_gold

    unique_gold = (
        fact.select("order_item_id")
        .distinct()
        .count()
    )

    # Quantités invalides Silver
    invalid_qty = items.filter(
        F.col("quantity").isNull()
        | (F.col("quantity") <= 0)
    ).count()

    # Unicité des commandes Silver
    total_orders = orders.count()

    unique_orders = (
        orders.select("order_id")
        .distinct()
        .count()
    )

    # Cohérence financière Gold
    financial_errors = fact.filter(
        F.abs(
            F.col("net_amount")
            - (
                F.col("gross_amount")
                - F.col("discount_amount")
            )
        ) > 0.02
    ).count()

    # Cohérence de la marge Gold
    margin_errors = fact.filter(
        F.abs(
            F.col("gross_margin")
            - (
                F.col("net_amount")
                - F.col("estimated_cost")
            )
        ) > 0.02
    ).count()

    # Présence des indicateurs de remise manquante
    missing_flags = items.filter(
        F.col("discount_rate").isNull()
        & (
            ~F.coalesce(
                F.col("discount_missing"),
                F.lit(False)
            )
        )
    ).count()

    # Définition des six contrôles
    checks = [
        ("gold_unique_order_items", total_gold - unique_gold, 0),
        ("silver_valid_quantities", invalid_qty, 0),
        ("silver_unique_orders", total_orders - unique_orders, 0),
        ("gold_financial_consistency", financial_errors, 0),
        ("gold_margin_consistency", margin_errors, 0),
        ("silver_missing_discount_flags", missing_flags, 0)
    ]

    checked_at = datetime.now()

    for check_name, observed, expected in checks:

        status = (
            "SUCCESS"
            if observed == expected
            else "FAILED"
        )

        message = (
            None
            if status == "SUCCESS"
            else (
                f"Valeur observée : {observed}, "
                f"valeur attendue : {expected}"
            )
        )

        results.append((
            execution_id,
            check_name,
            status,
            str(observed),
            str(expected),
            message,
            checked_at
        ))

    # Enregistrement des six résultats
    results_df = spark.createDataFrame(
        results,
        results_schema
    )

    (
        results_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(QUALITY_TABLE)
    )

    results_df.orderBy("check_name").show(truncate=False)

    # Blocage si au moins un contrôle échoue
    failed_checks = [
        result for result in results
        if result[2] == "FAILED"
    ]

    if failed_checks:
        raise RuntimeError(
            f"{len(failed_checks)} contrôle(s) qualité en échec."
        )

    execution_status = "SUCCESS"

    print("================================")
    print("DATA QUALITY : ALL CHECKS PASSED")
    print("================================")
    print("6 contrôles bloquants réussis.")


except Exception as exc:

    execution_status = "FAILED"
    error_message = str(exc)[:4000]

    print("DATA QUALITY : EXECUTION FAILED")
    print("Execution ID:", execution_id)
    print("Error:", error_message)

    raise


finally:

    # ========================================================
    # 5. MONITORING : UNE SEULE LIGNE PAR EXECUTION
    # ========================================================

    end_time = datetime.now()
    duration_seconds = perf_counter() - timer

    monitoring_data = [(
        execution_id,
        TASK_NAME,
        execution_status,
        start_time,
        end_time,
        float(duration_seconds),
        int(rows_processed),
        error_message
    )]

    monitoring_df = spark.createDataFrame(
        monitoring_data,
        monitoring_schema
    )

    (
        monitoring_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(MONITORING_TABLE)
    )

    print("================================")
    print("MONITORING SAVED")
    print("================================")
    print("Execution ID:", execution_id)
    print("Status:", execution_status)
    print("Rows processed:", rows_processed)
    print("Duration:", round(duration_seconds, 3), "seconds")


# ============================================================
# 6. REQUETES DE VERIFICATION
# ============================================================

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     execution_id,
# MAGIC     task_name,
# MAGIC     execution_status,
# MAGIC     start_time,
# MAGIC     end_time,
# MAGIC     duration_seconds,
# MAGIC     rows_processed,
# MAGIC     error_message
# MAGIC FROM ecommerce_platform.gold.pipeline_execution_log
# MAGIC ORDER BY start_time DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     execution_id,
# MAGIC     check_name,
# MAGIC     status,
# MAGIC     observed_value,
# MAGIC     expected_value,
# MAGIC     checked_at
# MAGIC FROM ecommerce_platform.gold.data_quality_check_results
# MAGIC ORDER BY checked_at DESC
# MAGIC LIMIT 30;
