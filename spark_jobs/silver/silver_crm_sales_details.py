"""
Silver cleaning — crm_sales_details
Issues fixed:
  1. sls_order_dt / ship_dt / due_dt stored as INT (20101229) → cast to DATE
  2. sls_price is negative           → take ABS value
  3. sls_sales is NULL/0/negative    → recalculate as quantity × |price|
  4. sls_sales ≠ quantity × price    → recalculate to enforce consistency
  5. Drop rows with NULL order_num
  6. Drop rows with quantity <= 0
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType


def int_to_date(col_name: str):
    """
    Converts an INT column storing dates as YYYYMMDD (e.g. 20101229) to a proper DATE.
    Steps:
      1. Cast integer to string → "20101229"
      2. Use to_date with explicit format → date(2010, 12, 29)
      3. If value is 0 or NULL, return NULL
    """
    return F.when(
        (F.col(col_name).isNotNull()) & (F.col(col_name).cast(IntegerType()) != 0),
        F.to_date(F.col(col_name).cast("string"), "yyyyMMdd")
    ).otherwise(F.lit(None).cast("date"))


def clean_crm_sales_details(spark: SparkSession,
                              bronze_path: str,
                              silver_path: str):

    print("[Silver] Reading Bronze crm_sales_details...")
    df = spark.read.parquet(bronze_path)
    raw_count = df.count()
    print(f"  Bronze rows: {raw_count:,}")

    # ── Fix 1: Drop rows with no order number (cannot be used for any analysis)
    df = df.filter(F.col("sls_ord_num").isNotNull())

    # ── Fix 2: Cast integer dates to proper DATE type ────────────────────────
    df = (
        df.withColumn("sls_order_dt", int_to_date("sls_order_dt"))
          .withColumn("sls_ship_dt",  int_to_date("sls_ship_dt"))
          .withColumn("sls_due_dt",   int_to_date("sls_due_dt"))
    )

    # ── Fix 3: Cast numeric columns ─────────────────────────────────────────
    df = (
        df.withColumn("sls_sales",    F.col("sls_sales").cast("integer"))
          .withColumn("sls_quantity", F.col("sls_quantity").cast("integer"))
          .withColumn("sls_price",    F.col("sls_price").cast("integer"))
          .withColumn("sls_cust_id", F.col("sls_cust_id").cast("integer"))
    )

    # ── Fix 4: Remove zero/negative quantity rows ────────────────────────────
    # These are test rows or reversals — not real sales events.
    df = df.filter(F.col("sls_quantity") > 0)

    # ── Fix 5: Correct negative prices ──────────────────────────────────────
    # A negative unit price is a data entry error. The absolute value is correct.
    df = df.withColumn("sls_price", F.abs(F.col("sls_price")))

    # ── Fix 6: Recalculate sls_sales when invalid ───────────────────────────
    # Business rule: sls_sales should always equal sls_quantity × sls_price.
    # If sls_sales is NULL, zero, negative, or disagrees with qty×price → recalculate.
    df = df.withColumn(
        "sls_sales",
        F.when(
            (F.col("sls_sales").isNull()) |
            (F.col("sls_sales") <= 0) |
            (F.col("sls_sales") != F.col("sls_quantity") * F.col("sls_price")),
            F.col("sls_quantity") * F.col("sls_price")
        ).otherwise(F.col("sls_sales"))
    )

    df = df.withColumn("_silver_processed_at", F.current_timestamp())

    clean_count = df.count()
    print(f"  Silver rows: {clean_count:,}  (removed {raw_count - clean_count:,} rows)")
    df.write.mode("overwrite").parquet(silver_path)
    print(f"  Written to: {silver_path}")

    return df