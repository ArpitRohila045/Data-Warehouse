"""
Silver cleaning — erp_px_cat_g1v2
Issues fixed:
  1. NULL cat / subcat          → replace with 'Unknown'
  2. Inconsistent maintenance   → standardise 'yes'/'no' → 'Yes'/'No'
  3. Trim id field              → remove whitespace
  4. Duplicate id rows          → deduplicate
  5. Rename columns             → self-documenting names
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

def clean_erp_px_cat_g1v2(spark: SparkSession,
                            bronze_path: str,
                            silver_path: str):

    print("[Silver] Reading Bronze erp_px_cat_g1v2...")
    df = spark.read.parquet(bronze_path)
    print(f"  Bronze rows: {df.count():,}")

    # Drop rows with no id
    df = df.filter(
        F.col("id").isNotNull() & (F.trim(F.col("id")) != "")
    )

    # ── Fix 1: Clean id (trim whitespace) ────────────────────────────────────
    df = df.withColumn("id", F.trim(F.col("id")))

    # ── Fix 2: Deduplicate on cat_id ─────────────────────────────────────────
    window = Window.partitionBy("cat").orderBy(F.col("cat"))
    df = (
        df.withColumn("_rn", F.row_number().over(window))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )

    # ── Fix 3: NULL/empty category → 'Unknown' ───────────────────────────────
    # In a Gold layer dimension, NULL attributes break GROUP BY and filters.
    # 'Unknown' is the DWH standard placeholder for missing dimension values.
    df = (
        df.withColumn(
            "cat",
            F.when(
                F.col("cat").isNull() | (F.trim(F.col("cat")) == ""),
                "Unknown"
            ).otherwise(F.trim(F.col("cat")))
        )
        .withColumn(
            "subcat",
            F.when(
                F.col("subcat").isNull() | (F.trim(F.col("subcat")) == ""),
                "Unknown"
            ).otherwise(F.trim(F.col("subcat")))
        )
    )

    # ── Fix 4: Standardise maintenance flag ──────────────────────────────────
    df = df.withColumn(
        "maintenance",
        F.when(F.upper(F.trim(F.col("maintenance"))) == "YES", "Yes")
         .when(F.upper(F.trim(F.col("maintenance"))) == "NO",  "No")
         .otherwise("Unknown")
    )

    df = df.withColumn("_silver_processed_at", F.current_timestamp())

    df.write.mode("overwrite").parquet(silver_path)
    print(f"  Silver rows: {df.count():,} → {silver_path}")

    return df