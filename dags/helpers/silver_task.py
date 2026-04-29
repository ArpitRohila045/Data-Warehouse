"""
Silver task helpers — one function per table.
Each is a thin wrapper around the PySpark cleaning jobs.
Keeping them as separate callables means Airflow can run them in parallel
(the DAG sets them as independent tasks with no inter-dependency).
"""

import sys
sys.path.insert(0, '/opt/airflow')

import os
from loguru import logger
from pyspark.sql import SparkSession
from core.sparkSession import get_shared_spark


def _silver_path(table:str) -> tuple:
    """Return (bronze_path, silver_path) for a given table name."""
    bronze = f"s3a://finvault-bronze/{table}"
    silver = f"s3a://finvault-silver/{table}"
    return bronze, silver


def silver_crm_cust_info(**context):
    from spark_jobs.silver.silver_crm_cust_info import clean_crm_cust_info
    spark = get_shared_spark("FinVault-Airflow-Silver-CrmCust")
    b, s  = _silver_path("crm_cust_info")
    df    = clean_crm_cust_info(spark, b, s)
    count = df.count()
    spark.stop()
    context["ti"].xcom_push(key="silver_crm_cust_rows", value=count)
    logger.success(f"[Airflow] silver_crm_cust_rows: {count} clean row")
    return count

def silver_crm_prd_info(**context):
    from spark_jobs.silver.silver_crm_prd_info import clean_crm_prd_info
    spark = get_shared_spark("FinVault-Airflow-Silver-CrmPrd")
    b, s  = _silver_path("crm_prd_info")
    df    = clean_crm_prd_info(spark, b, s)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='silver_crm_prd_rows', value=count)
    logger.success(f"[Airflow] silver_crm_prd_info: {count:,} clean rows")
    return count

def silver_crm_sales_details(**context):
    from spark_jobs.silver.silver_crm_sales_details import clean_crm_sales_details
    spark = get_shared_spark("FinVault-Airflow-Silver-CrmSales")
    b, s  = _silver_path("crm_sales_details")
    df    = clean_crm_sales_details(spark, b, s)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='silver_crm_sales_rows', value=count)
    logger.success(f"[Airflow] silver_crm_sales_details: {count:,} clean rows")
    return count


def silver_erp_cust_az12(**context):
    from spark_jobs.silver.silver_erp_cust_az12 import clean_erp_cust_az12
    spark = get_shared_spark("FinVault-Airflow-Silver-ErpCust")
    b, s  = _silver_path("erp_cust_az12")
    df    = clean_erp_cust_az12(spark, b, s)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='silver_erp_cust_rows', value=count)
    return count

def silver_erp_loc_a101(**context):
    from spark_jobs.silver.silver_erp_loc_a101 import clean_erp_loc_a101
    spark = get_shared_spark("FinVault-Airflow-Silver-ErpLoc")
    b, s  = _silver_path("erp_loc_a101")
    df    = clean_erp_loc_a101(spark, b, s)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='silver_erp_loc_rows', value=count)
    return count


def silver_erp_px_cat_g1v2(**context):
    from spark_jobs.silver.silver_erp_px_cat_g1v2 import clean_erp_px_cat_g1v2
    spark = get_shared_spark("FinVault-Airflow-Silver-ErpCat")
    b, s  = _silver_path("erp_px_cat_g1v2")
    df    = clean_erp_px_cat_g1v2(spark, b, s)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='silver_erp_cat_rows', value=count)
    return count

















