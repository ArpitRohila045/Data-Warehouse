"""
Runs all 4 Gold jobs in the correct dependency order:
  1. dim_date      (no dependencies)
  2. dim_customers (depends on Silver only)
  3. dim_products  (depends on Silver only)
  4. fact_sales    (depends on all 3 dimensions above being in PostgreSQL)

Uses one shared SparkSession to avoid JVM startup overhead per job.
"""

import time
from core.sparkSession             import get_shared_spark
from spark_jobs.gold.dim_date      import load_dim_date
from spark_jobs.gold.dim_customers import load_dim_customers
from spark_jobs.gold.dim_products  import load_dim_products
from spark_jobs.gold.fact_sales    import load_fact_sales

def main():
    print("=" * 60)
    print("  FinVault — Phase 4 Gold Layer Load")
    print("=" * 60)
    total_start = time.time()

    spark = get_shared_spark("FinVault-Gold-AllTables")
    spark.sparkContext.setLogLevel("WARN")

    jobs = [
        ("dim_date",      load_dim_date),
        ("dim_customers", load_dim_customers),
        ("dim_products",  load_dim_products),
        ("fact_sales",    load_fact_sales),
    ]

    results = []
    for name, fn in jobs:
        t0 = time.time()
        try:
            fn(spark)
            results.append((name, "OK", round(time.time() - t0, 1)))
        except Exception as e:
            print(f"\n  ERROR in {name}: {e}\n")
            results.append((name, f"FAILED", round(time.time() - t0, 1)))

    spark.stop()

    print("\n" + "=" * 60)
    print(f"  {'Table':<20} {'Status':<10} {'Seconds':>8}")
    print(f"  {'-'*45}")
    for name, status, secs in results:
        print(f"  {name:<20} {status:<10} {secs:>8.1f}s")
    print(f"\n  Total time: {round(time.time() - total_start, 1)}s")
    print("=" * 60)


if __name__ == "__main__":
    main()