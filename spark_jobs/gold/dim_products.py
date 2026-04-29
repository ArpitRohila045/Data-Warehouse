"""
Gold — dim_products
Joins two Silver tables:
  - silver crm_prd_info     (product master: name, cost, line, dates)
  - silver erp_px_cat_g1v2  (category enrichment: category, subcategory)

Join key: crm_prd_info.cat_id = erp_px_cat_g1v2.cat_id
  (cat_id was extracted from the prd_key string during Silver cleaning)

Filter: only include currently active products (prd_end_dt IS NULL).
Expired products are kept in Silver for historical analysis but excluded
from the Gold dimension to keep reports clean.
"""

import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from core.sparkSession import get_pg_properties

SILVER = "s3a://finvault-silver"

def load_dim_products(spark : SparkSession):
    print("[Gold] Building dim_products")

    print("Loading :- [crm_cust_info, erp_px_cat_g1v2]")
    # ── Read Silver tables 
    crm_prd_info = spark.read.parquet(f"{SILVER}/crm_prd_info")
    erp_px_cat_g1v2 = spark.read.parquet(f"{SILVER}/erp_px_cat_g1v2")

    # ── Filter: only active products 
    # prd_end_dt IS NULL means no end date has been set → product is still active.
    # This was derived during Silver cleaning using the LEAD window function.
    prd_active = crm_prd_info.filter(F.col("prd_end_dt").isNull())

    print(f"  crm_prd_info (Silver): {crm_prd_info.count():,} total, "f"{prd_active.count():,} active")

    # -- Join product master -> category enrichment
    df = (
        prd_active.alias("p")
        .join(erp_px_cat_g1v2.alias("c"), F.col("p.cat_id") == F.col("c.id"), how="left")
    )
    
    # -- Select final columns
    df = df.select(
        F.col("p.prd_id").cast("int").alias("product_id"),
        F.col("p.prd_key").alias("product_number"),
        F.trim(F.col("p.prd_nm")).alias("product_name"),
        
        F.col('p.cat_id').alias("category_id"),
        # Category columns from ERP enrichment
        # If the LEFT JOIN found no match, coalesce to 'Unknown'
        F.coalesce(F.col("c.cat"),    F.lit("Unknown")).alias("category"),
        F.coalesce(F.col("c.subcat"), F.lit("Unknown")).alias("subcategory"),

        F.col("p.prd_line").alias("product_line"),
        F.col("p.prd_cost").cast("int").alias("unit_cost"),

        F.coalesce(F.col("c.maintenance"), F.lit("Unknown")).alias("maintenance"),
        F.col("p.prd_start_dt").alias("start_date"),
    )

    # -- Add surrogate key
    df = df.withColumn(
        "product_key",
        F.row_number().over(Window.orderBy(["start_date", "product_number"]))
    )

    col_order = [
        "product_key", "product_id", "product_number", "product_name",
        "category_id", "category", "subcategory", "maintenance",
        "unit_cost", "product_line", "start_date"
    ]

    df = df.select(col_order)

    print(f"  dim_products rows: {df.count():,}")

    pg = get_pg_properties()
    df.write.jdbc(
        url=pg["url"],
        table="gold.dim_products",
        mode="overwrite",
        properties=pg["properties"],
    )
    print("  Written → gold.dim_products (PostgreSQL)")
    return df

if __name__ == "__main__":
    spark = get_spark("FinVault-Gold-DimProducts")
    load_dim_products(spark)
    spark.stop()
