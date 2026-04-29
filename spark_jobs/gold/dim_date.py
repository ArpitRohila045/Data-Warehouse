"""
Gold — dim_date
Generates a complete date spine from 2010-01-01 to 2030-12-31 using Python
(no Silver source needed — this dimension is fully derived).
Why a date dimension? It lets analysts filter/group by year, quarter, month,
weekday etc. with a single JOIN instead of computing date parts on every query.
"""

import os
import pandas as pd
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from core.sparkSession import get_pg_properties
from loguru import logger

def build_data_spine(start : str = "2010-01-01", end : str = "2030-12-31") -> pd.DataFrame:
    """
    Build a pandas DataFrame with one row per calendar day.
    We use pandas here because date arithmetic is easier than PySpark for
    a sequential range generation. We convert to Spark immediately after.
    """
    start_dt=date.fromisoformat(start)
    end_dt=date.fromisoformat(end)
    days = (end_dt - start_dt).days + 1

    records = []

    for i in range(1, days):
        d = start_dt + timedelta(days=i)
        records.append({
            # date_key is YYYYMMDD integer — matches INT dates in crm_sales_details
            "date_key":     int(d.strftime("%Y%m%d")),
            "full_date":    d.isoformat(),
            "year":         d.year,
            "month":        d.month,
            "month_name":   d.strftime("%B"),
            "quater":       (d.month - 1) // 3 + 1,
            "week_of_year": str(d.strftime("W")),
            "day_of_month": d.day,
            "day_name":     d.strftime("%A"),
            "is_weekday":   d.weekday < 5,
            "is_month_start":d.day == 1,
            # Last day of month: check if tomorrow's month differs
            "is_month_end":   (d + timedelta(days=1)).month != d.month,
        })
    
    return pd.DataFrame(records)

def load_dim_date(spark : SparkSession):
    logger.info("[Gold] Building the dim_date...")
    pdf = build_data_spine()
    df = spark.createDataFrame(pdf)

    # type casting
    df = (
        df.withColumn("data_key", F.col("date_key").cast("int"))
        .withColumn("full_date", F.to_date("full_date"))
        .withColumn("year", F.col("year").cast("smallint"))
        .withColumn("month", F.col("month").cast("smallint"))
        .withColumn("quater", F.col("quater").cast("smallint"))
        .withColumn("week_of_year", F.col("week_of_year").cast("smallint"))
        .withColumn("day_of_month", F.col("day_of_month").cast("smallint"))
        .withColumn("is_weekday", F.col("is_weekday").cast("boolean"))
        .withColumn("is_month_start", F.col("is_month_start").cast("boolean"))
        .withColumn("is_month_end", F.col("is_month_end").cast("boolean"))
    )

    print(f"  dim_date rows: {df.count():,}  ({pdf['year'].min()}–{pdf['year'].max()})")

    pg = get_pg_properties()
    df.write.jdbc(
        url=pg["url"],
        table="gold.dim_date",
        media="overwrite",
        properties=pg["properties"],
    )

    print("  Written → gold.dim_date (PostgreSQL)")
    return df

if __name__ == "__main__":
    spark = get_session("FinVault-Gold-DimDate")
    load_dim_date(spark=spark)
    spark.stop
