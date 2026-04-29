"""
Silver cleaning — crm_prd_info
Issues fixed:
  1. Extract cat_id from the embedded prd_key string
  2. NULL prd_cost           → replace with 0
  3. NULL prd_end_dt         → derive using LEAD window (next version start - 1 day)
  4. Inconsistent prd_line codes → decode M/R/S/T to full names
  5. Drop NULL prd_id rows
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

def clean_crm_prd_info(spark: SparkSession,
                        bronze_path: str,
                        silver_path: str):

    print("[Silver] Reading Bronze crm_prd_info...")
    df = spark.read.parquet(bronze_path)
    print(f"  Bronze rows: {df.count():,}")

    # ── Fix 1: Drop NULL prd_id ──────────────────────────────────────────────
    df = df.filter(F.col("prd_id").isNotNull())

    # ── Fix 2: Extract cat_id from prd_key ───────────────────────────────────
    # prd_key format example: "CO-RF-FR-R92B-58"
    # The category id in ERP is formed from the first two segments before
    # the 3rd dash. We use regexp_extract to pull it cleanly.
    # Pattern: take everything before the 3rd hyphen, remove remaining hyphens.
    df = df.withColumn(
        "cat_id",
        F.regexp_replace(
            F.regexp_extract(F.col("prd_key"), r"^([^-]+-[^-]+)", 1),
            "-", "_"
        )
    )

    df = df.withColumn(
        "prd_key",
        F.expr("substring(prd_key, 7)")
    )
    
    # ── Fix 3: NULL prd_cost → 0 ────────────────────────────────────────────
    # A NULL cost would propagate to all downstream margin calculations,
    # turning every result NULL. Default to 0 (cost unknown, not free).
    df = df.withColumn(
        "prd_cost",
        F.when(F.col("prd_cost").isNull(), F.lit(0))
         .otherwise(F.col("prd_cost").cast("integer"))
    )

    # ── Fix 4: Decode prd_line single-letter codes ───────────────────────────
    df = df.withColumn(
        "prd_line",
        F.when(F.upper(F.trim(F.col("prd_line"))) == "M", "Mountain")
         .when(F.upper(F.trim(F.col("prd_line"))) == "R", "Road")
         .when(F.upper(F.trim(F.col("prd_line"))) == "S", "Other Sale")
         .when(F.upper(F.trim(F.col("prd_line"))) == "T", "Touring")
         .otherwise(F.col("prd_line"))   # keep if already decoded
    )

    # ── Fix 5: Derive prd_end_dt using LEAD window function ──────────────────
    # If prd_end_dt is NULL, the product row is the current/active version.
    # We derive its effective end date as:
    #   (start_dt of the NEXT version of the same product) - 1 day
    # If there is no next version, end_dt stays NULL (still active).
    df = df.withColumn("prd_start_dt", F.to_date("prd_start_dt"))
    df = df.withColumn("prd_end_dt",   F.to_date("prd_end_dt"))

    window = Window.partitionBy("prd_key").orderBy("prd_start_dt")
    df = df.withColumn(
        "prd_end_dt",
        F.when(
            F.col("prd_end_dt").isNull(),
            F.date_add(F.lead("prd_start_dt").over(window), -1)
        ).otherwise(F.col("prd_end_dt"))
    )

    df = df.withColumn("_silver_processed_at", F.current_timestamp())

    df.write.mode("overwrite").parquet(silver_path)
    print(f"  Silver rows: {df.count():,} → {silver_path}")

    return df
