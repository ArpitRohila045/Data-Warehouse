"""
Silver cleaning — crm_cust_info
Issues fixed:
  1. Duplicate cst_id rows           → keep latest by cst_create_date
  2. Leading/trailing whitespace     → trim all string columns
  3. Inconsistent gender values      → standardise to Male/Female/Unknown
  4. Inconsistent marital_status     → standardise to Married/Single/Unknown
  5. NULL cst_id rows                → drop (no PK = useless row)
"""

from loguru import logger 
from pyspark.sql import SparkSession
from pyspark.sql import Window, functions as F

def clean_crm_cust_info(
        spark : SparkSession,
        bronzePath : str,
        silverPath : str
):
    logger.info("[Silver] Reading Bronze crm_cust_info.")
    df = spark.read.parquet(bronzePath)
    row_count = df.count()
    logger.info(f"Read sucessfull: {row_count} rows.")

    # -- Fix 1: Drop rows where cst_id is NULL 
    # A row without a primary key cannot be joined to any other table.
    # In production, these would be routed to a dead-letter queue for manual review.,
    df = df.filter(F.col("cst_id").isNotNull())


    # -- Fix 2: Deduplicate,  keep most recent record per cst_id 
    # ROW_NUMBER over a window partitioned by cst_id, ordered by create_date DESC.
    # rn=1 = the latest record. This is the canonical deduplication pattern in DWH.
    window = Window.partitionBy("cst_id").orderBy(F.col("cst_create_date").desc())
    df = (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # -- Fix 3: Trim all string columns 
    # CRM exports often have leading/trailing spaces from form fields.
    # We trim every string column in one pass rather than column by column.

    df = (
        df.withColumn("cst_firstname", F.trim(F.col("cst_firstname")))
        .withColumn("cst_lastname", F.trim(F.col("cst_lastname")))
    )

    # -- Fix 4: Standardise cst_gender 
    # Source has: 'M', 'Male', 'F', 'Female', 'n/a', NULL, ''
    # Target:     'Male', 'Female', 'Unknown',
    df = (
        df.withColumn("cst_gndr", 
            F.when(F.upper(F.trim(F.col("cst_gndr"))).isin("M", "MALE"), "Male")
            .when(F.upper(F.trim(F.col("cst_gndr"))).isin("F", "FEMALE"), "Female")
            .otherwise("Unknown")
        )
    )

    # -- Fix 5: Standardise cst_marital_status 
    # Source has: 'M', 'S', 'n/a', NULL, ''
    # Target:     'Married', 'Single', 'Unknown',
    df = (
        df.withColumn("cst_marital_status", 
            F.when(F.upper(F.col("cst_marital_status")) == "M", "Married")
            .when(F.upper(F.col("cst_marital_status")) == "S", "Single")
            .otherwise("Unknown")
        )
    )

    # ── Add Silver metadata ──────────────────────────────────────────────────
    df = df.withColumn("_silver_processed_at", F.current_timestamp())

    clean_count=df.count()
    logger.info(f"crm_cust_info Sucessfully cleaned: Silver rows: {clean_count:,} (removed {row_count - clean_count:,} rows)")

    
    # ── Write to MinIO Silver (Parquet, overwrite mode) ──────────────────────
    df.write.mode("overwrite").parquet(silverPath)
    logger.info(f"Transformed crm_cust_info stored sucessfully at {silverPath}")
