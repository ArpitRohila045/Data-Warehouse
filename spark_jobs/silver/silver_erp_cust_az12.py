"""
Silver cleaning — erp_cust_az12
Issues fixed:
  1. cid has "NAS" prefix           → strip and cast to INT for joining
  2. bdate is in the future         → set to NULL (impossible birthdate)
  3. bdate is before 1924-01-01     → set to NULL (unrealistic age)
  4. Inconsistent gender values     → standardise to Male/Female/Unknown
  5. Duplicate cid rows             → deduplicate
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from core.sparkSession import get_shared_spark


def clean_erp_cust_az12(spark: SparkSession,
                          bronze_path: str,
                          silver_path: str):

    print("[Silver] Reading Bronze erp_cust_az12...")
    df = spark.read.parquet(bronze_path)
    print(f"  Bronze rows: {df.count():,}")

    # ── Fix 1: Drop NULL cid rows ────────────────────────────────────────────
    df = df.filter(F.col("cid").isNotNull())

    # ── Fix 2: Strip "NAS" prefix from cid and cast to INT ───────────────────
    # ERP exports cid as "NAS12345". CRM stores the same customer as cst_id=12345.
    # Stripping the prefix and casting to INT allows a direct join in Gold layer.
    F.when(F.col("cid").startswith("NAS"),
            F.substring(F.col("cid"), 4, 100)
          ).otherwise(F.col("cid"))


    # ── Fix 3: Deduplicate on cst_id (keep first non-null bdate) ─────────────
    window = Window.partitionBy("cid").orderBy(F.col("bdate").desc_nulls_last())
    df = (
        df.withColumn("_rn", F.row_number().over(window))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )

    # ── Fix 4: Validate and clean bdate ─────────────────────────────────────
    df = df.withColumn("bdate", F.to_date("bdate"))
    df = df.withColumn(
        "bdate",
        F.when(F.col("bdate") > F.current_date(), F.lit(None).cast("date"))
         .when(F.col("bdate") < F.lit("1924-01-01").cast("date"), F.lit(None).cast("date"))
         .otherwise(F.col("bdate"))
    )

    # ── Fix 5: Standardise gender ────────────────────────────────────────────
    df = df.withColumn(
        "gen",
        F.when(F.upper(F.trim(F.col("gen"))).isin("M", "MALE"),   "Male")
         .when(F.upper(F.trim(F.col("gen"))).isin("F", "FEMALE"), "Female")
         .otherwise("Unknown")
    )

    df = df.withColumn("_silver_processed_at", F.current_timestamp())

    df.write.mode("overwrite").parquet(silver_path)
    print(f"  Silver rows: {df.count():,} → {silver_path}")

    return df

