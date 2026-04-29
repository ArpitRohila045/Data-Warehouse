"""
Gold — fact_sales
Grain: one row = one order line item from crm_sales_details.

This job resolves the natural keys in the Silver sales table into
surrogate keys from the Gold dimensions. This is the critical step
that makes the star schema work — analysts query:
  fact_sales JOIN dim_customers ON customer_key
rather than dealing with raw cst_id integers.

Surrogate key resolution:
  sls_cust_id  → dim_customers.customer_key  (via customer_id)
  sls_prd_key  → dim_products.product_key    (via product_key_code)
  sls_order_dt → dim_date.date_key           (direct int match)

Profit calculation:
  profit = sales_amount - (quantity × unit_cost)
  unit_cost is denormalised from dim_products into the fact row.
  This is DWH best practice — avoids a join just to compute profit in reports.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from core.sparkSession import get_pg_properties
from loguru import logger

SILVER = "s3a://finvault-silver"

def load_fact_sales(spark : SparkSession):
    logger.info("\n[Gold] Building fact_sales...")

    # ── Read Silver sales
    logger.info("Loading:- [crm_sales_details]")
    sales = spark.read.parquet(f"{SILVER}/crm_sales_details")
    logger.info(f"Loaded crm_sales_details (Silver): {sales.count():,} rows")

    # ── Read Gold dimensions (already in PostgreSQL — re-read for key lookup)
    pg = get_pg_properties()

    dim_cust = spark.read.jdbc(
        url=pg["url"],
        table="gold.dim_customers",
        properties=pg["properties"],
    ).select("customer_key", "customer_id")

    dim_prod = spark.read.jdbc(
        url=pg["url"],
        table="gold.dim_products",
        properties=pg["properties"],
    ).select("product_key", "product_number")

    # dim_date = spark.read.jdbc(
    #     url=pg["url"],
    #     table="gold.dim_date",
    #     properties=pg["properties"],
    # ).select("date_key", "full_date")


    # -- Resolve customer surrogate key 
    # sls_cust_id maps to dim_customers.customer_id
    sales = (
        sales.join(
            dim_cust.withColumnRenamed("customer_key", "_customer_key"),
            sales["sls_cust_id"] == dim_cust["customer_id"],
            how="left"
        )
    )

    # -- Resolve product surrogate key 
    # sls_prd_key (string) maps to dim_products.product_key_code
    # We also pull unit_cost from the dimension for profit calculation
    sales = (
        sales.join(
            dim_prod.withColumnRenamed("product_key",  "_product_key"),
            sales["sls_prd_key"] == dim_prod["product_number"],
            how="left"
        )
    )

    # ── Resolve date surrogate keys ───────────────────────────────────────────
    # order_dt, ship_dt, due_dt are all already proper DATE columns from Silver.
    # dim_date has full_date (DATE) and date_key (INT YYYYMMDD).
    # We join on full_date = sls_order_dt etc.
    # sales = (
    #     sales
    #     .join(
    #         dim_date
    #           .withColumnRenamed("date_key",  "_order_date_key")
    #           .withColumnRenamed("full_date", "_order_full_date"),
    #         sales["sls_order_dt"] == F.col("_order_full_date"),
    #         how="left"
    #     )
    #     .join(
    #         dim_date
    #           .withColumnRenamed("date_key",  "_ship_date_key")
    #           .withColumnRenamed("full_date", "_ship_full_date"),
    #         sales["sls_ship_dt"] == F.col("_ship_full_date"),
    #         how="left"
    #     )
    #     .join(
    #         dim_date
    #           .withColumnRenamed("date_key",  "_due_date_key")
    #           .withColumnRenamed("full_date", "_due_full_date"),
    #         sales["sls_due_dt"] == F.col("_due_full_date"),
    #         how="left"
    #     )
    # )


    # ── Build final fact table ────────────────────────────────────────────────
    df = sales.select(
        F.col("sls_ord_num").alias("order_number"),

        # Surrogate FK columns (resolved above)
        F.col("_product_key").alias("product_key"),
        F.col("_customer_key").alias("customer_key"),
        F.col("sls_order_dt").alias("order_date"),
        F.col("sls_ship_dt").alias("ship_date"),
        F.col("sls_due_dt").alias("due_date"),

        # Measures
        F.col("sls_sales").alias("amount"),
        F.col("sls_quantity").alias("quantity"),
        F.col("sls_price").alias("price"),

        # # Derived measure: profit = revenue − cost
        # # Calculated here once and stored — never compute in the BI layer
        # F.when(
        #     F.col("_unit_cost").isNotNull(),
        #     F.col("sls_sales").cast("int")
        #     - (F.col("sls_quantity").cast("int") * F.col("_unit_cost").cast("int"))
        # ).otherwise(F.lit(None).cast("int")).alias("profit"),
    )

    row_count = df.count()
    unresolved_customers = df.filter(F.col("customer_key").isNull()).count()
    unresolved_products  = df.filter(F.col("product_key").isNull()).count()

    print(f"  fact_sales rows        : {row_count:,}")
    print(f"  Unresolved customers   : {unresolved_customers:,}  (no dim match)")
    print(f"  Unresolved products    : {unresolved_products:,}  (no dim match)")

    pg = get_pg_properties()
    df.write.jdbc(
        url=pg["url"],
        table="gold.fact_sales",
        mode="overwrite",
        properties=pg["properties"],
    )
    print("  Written → gold.fact_sales (PostgreSQL)")
    return df


if __name__ == "__main__":
    spark = get_spark("FinVault-Gold-FactSales")
    load_fact_sales(spark)
    spark.stop()