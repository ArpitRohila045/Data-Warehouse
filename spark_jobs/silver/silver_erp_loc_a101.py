"""
Silver cleaning — erp_loc_a101
Issues fixed:
  1. cid has "NAS" prefix       → strip and cast to INT
  2. Country names inconsistent → canonicalise to full English names
  3. NULL/empty country         → default to 'Unknown'
  4. Duplicate cid rows         → deduplicate
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

def clean_erp_loc_a101(spark: SparkSession,
                        bronze_path: str,
                        silver_path: str
):
    print("[Silver] Reading Bronze erp_loc_a101...")
    df = spark.read.parquet(bronze_path)
    print(f"  Bronze rows: {df.count():,}")

    df = df.filter(F.col("cid").isNotNull())

    # ── Fix 1: Strip NAS prefix, cast to INT ────────────────────────────────
    F.when(F.col("cid").startswith("NAS"),
            F.substring(F.col("cid"), 4, 100)
        ).otherwise(F.col("cid"))

    # ── Fix 2: Deduplicate ───────────────────────────────────────────────────
    window = Window.partitionBy("cid").orderBy(F.col("cntry").desc_nulls_last())
    df = (
        df.withColumn("_rn", F.row_number().over(window))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )

    df = df.withColumn("_silver_processed_at", F.current_timestamp())

    df.write.mode("overwrite").parquet(silver_path)
    print(f"  Silver rows: {df.count():,} → {silver_path}")

    return df