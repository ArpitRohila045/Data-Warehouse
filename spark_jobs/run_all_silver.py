"""
Runs all 6 Silver cleaning jobs in sequence using one shared SparkSession.
Reusing the same session avoids the JVM startup overhead of launching 6 separate sessions.
"""

import os, time
from pyspark.sql import SparkSession
from core.config import settings

from spark_jobs.silver.silver_crm_cust_info     import clean_crm_cust_info
from spark_jobs.silver.silver_crm_prd_info      import clean_crm_prd_info
from spark_jobs.silver.silver_crm_sales_details import clean_crm_sales_details
from spark_jobs.silver.silver_erp_cust_az12     import clean_erp_cust_az12
from spark_jobs.silver.silver_erp_loc_a101      import clean_erp_loc_a101
from spark_jobs.silver.silver_erp_px_cat_g1v2   import clean_erp_px_cat_g1v2


BRONZE = "s3a://finvault-bronze"
SILVER = "s3a://finvault-silver"


def get_shared_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FinVault-Silver-AllTables")
        .config("spark.hadoop.fs.s3a.endpoint",
                settings.MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",
                settings.MINIO_ROOT_USER)
        .config("spark.hadoop.fs.s3a.secret.key",
                settings.MINIO_ROOT_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )


def main():
    print("=" * 60)
    print("  FinVault — Phase 3 Silver Cleaning — All Tables")
    print("=" * 60)
    start = time.time()

    spark = get_shared_spark()
    spark.sparkContext.setLogLevel("WARN")   # suppress INFO noise

    jobs = [
        (clean_crm_cust_info,     "crm_cust_info"),
        (clean_crm_prd_info,      "crm_prd_info"),
        (clean_crm_sales_details, "crm_sales_details"),
        (clean_erp_cust_az12,     "erp_cust_az12"),
        (clean_erp_loc_a101,      "erp_loc_a101"),
        (clean_erp_px_cat_g1v2,   "erp_px_cat_g1v2"),
    ]

    results = []
    for fn, table in jobs:
        t0 = time.time()
        try:
            fn(spark, f"{BRONZE}/{table}", f"{SILVER}/{table}")
            results.append((table, "OK", round(time.time() - t0, 1)))
        except Exception as e:
            print(f"  ERROR in {table}: {e}")
            results.append((table, f"FAILED: {e}", round(time.time() - t0, 1)))

    spark.stop()

    print("\n" + "=" * 60)
    print(f"  {'Table':<28} {'Status':<12} {'Seconds':>7}")
    print(f"  {'-'*55}")
    for table, status, secs in results:
        print(f"  {table:<28} {status:<12} {secs:>7.1f}s")
    print(f"\n  Total: {round(time.time() - start, 1)}s")
    print("=" * 60)


if __name__ == "__main__":
    main()