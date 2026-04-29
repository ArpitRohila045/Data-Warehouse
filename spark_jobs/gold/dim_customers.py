"""
Gold — dim_customers
Joins three Silver tables:
  - silver crm_cust_info   (primary customer record)
  - silver erp_cust_az12   (birthdate + gender supplement from ERP)
  - silver erp_loc_a101    (country from ERP)

Join strategy: LEFT JOIN from CRM outward.
CRM is the system of record for customer identity.
ERP tables are enrichment — if they don't have a match, we keep the
CRM record anyway rather than losing customers.

Gender conflict resolution rule:
  CRM gender ≠ 'Unknown'  → trust CRM
  CRM gender == 'Unknown' → use ERP gender as fallback
This is documented as an explicit business rule, not a silent assumption.

Surrogate key: monotonically_increasing_id() gives a unique int per row.
In production this would come from a sequence or identity column, but for a
local DWH project monotonically_increasing_id() is sufficient.
"""


import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from core.sparkSession import get_pg_properties, get_shared_spark

SILVER = "s3a://finvault-silver"

def load_dim_customers(spark : SparkSession):
    print("\n[Gold] Building dim_customers...")
    
    print("Loading :- [crm_cust_info, erp_cust_az12, erp_loc_a101]")
    cust = spark.read.parquet(f"{SILVER}/crm_cust_info")
    az12 = spark.read.parquet(f"{SILVER}/erp_cust_az12")
    loc = spark.read.parquet(f"{SILVER}/erp_loc_a101")

    # ── Join CRM → ERP demographics → ERP location ──────────────────────────
    # We alias tables to avoid column name collisions after joins
    df = (
        cust.alias('c')
        .join(az12.alias('a'), F.col("c.cst_key") == F.col("a.cid"), how="left")
        .join(loc.alias('l'), F.col("c.cst_key") == F.col("l.cid"), how="left")
    )

    # ── Select columns ──────────────────────────────────
    df = df.select(
        # Natural / business key — kept for traceability back to source
        F.col("c.cst_id").alias("customer_id"),

        F.col("c.cst_key").alias("customer_number"),
        F.col("c.cst_firstname").alias("first_name"),
        F.col("c.cst_lastname").alias("last_name"),

        # Birthdate from ERP — CRM doesn't store it
        F.col("a.bdate").alias("birthdate"),

        # Derived age — calculated at load time, refreshed on each Gold run
        F.when(
            F.col("a.bdate").isNotNull(),
            F.floor(F.months_between(F.current_date() , F.col("a.bdate")) / 12)
            .cast("smallint")
        ).otherwise(F.lit(None).cast("smallint")).alias("age"),

        F.col("c.cst_marital_status").alias("marital_status"),

        # Data integration :-           The gender is from two source systems CRM and ERP.
        # Gender conflict resolution:-  CRM is the master table, ERP is fallback.
        F.when(
            F.col("c.cst_gndr") != "Unknown",
            F.col("c.cst_gndr")
        ).otherwise(
            F.coalesce(F.col("a.gen"), F.lit("Unknown"))
        ).alias("gender"),

        # Country from ERP location table
        F.coalesce(F.col("l.cntry"), F.lit("Unknown")).alias("country"),
        F.col("c.cst_create_date").alias("create_date"),
    )

     # ── Add surrogate key ────────────────────────────────────────────────────
    # monotonically_increasing_id() gives a unique, non-sequential int per row.
    # We add 1 so surrogate keys start at 1, not 0.
    df = df.withColumn(
        "customer_key",
        F.row_number().over(Window.orderBy(F.lit(1)))
    )

    # Reorder: surrogate key first (DWH convention)
    col_order = [
        "customer_key", "customer_id", "customer_number",
        "first_name", "last_name", "age", "country", "marital_status", "gender",
        "birthdate", "create_date"
    ]

    df = df.select(col_order)

    row_count = df.count()
    print(f"  dim_customers rows: {row_count:,}")

    # ── Write to PostgreSQL ──────────────────────────────────────────────────
    pg = get_pg_properties()
    df.write.jdbc(
        url=pg["url"],
        table="gold.dim_customers",
        mode="overwrite",
        properties=pg["properties"],
    )
    print("  Written → gold.dim_customers (PostgreSQL)")
    return df

if __name__ == "__main__":
    spark = get_shared_spark("FinVault-Gold-DimCustomers")
    load_dim_customers(spark)
    spark.stop()

