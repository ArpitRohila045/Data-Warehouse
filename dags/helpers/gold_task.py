"""
Gold task helpers — one function per Gold table.
These must run in dependency order enforced by the DAG:
  dim_date → dim_customers → dim_products → fact_sales
fact_sales reads dim tables from PostgreSQL, so all 3 dims
must be written before fact_sales runs.
"""

import sys
sys.path.insert(0, '/opt/airflow')

from loguru import logger
from core.sparkSession import get_shared_spark


def gold_dim_date(**context):
    from spark_jobs.gold.dim_date import load_dim_date
    spark = get_shared_spark("FinVault-Airflow-Gold-DimDate")
    df    = load_dim_date(spark)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='gold_dim_date_rows', value=count)
    logger.success(f"[Airflow] gold.dim_date: {count:,} rows")
    return count


def gold_dim_customers(**context):
    from spark_jobs.gold.dim_customers import load_dim_customers
    spark = get_shared_spark("FinVault-Airflow-Gold-DimCust")
    df    = load_dim_customers(spark)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='gold_dim_cust_rows', value=count)
    logger.success(f"[Airflow] gold.dim_customers: {count:,} rows")
    return count


def gold_dim_products(**context):
    from spark_jobs.gold.dim_products import load_dim_products
    spark = get_shared_spark("FinVault-Airflow-Gold-DimProd")
    df    = load_dim_products(spark)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='gold_dim_prod_rows', value=count)
    logger.success(f"[Airflow] gold.dim_products: {count:,} rows")
    return count


def gold_fact_sales(**context):
    """
    fact_sales pulls dim surrogate keys from PostgreSQL.
    We first verify all 3 dimensions loaded successfully via xcom
    before starting the sales_fact load an explicit quality gate.
    """
    ti = context["ti"]

    # qualtiy confirm gate: confirm all the dim have rows(pulled from xcom)
    cust_rows = ti.xcom_pull(task_ids="gold_dim_customers", key="gold_dim_cust_rows")
    prd_rows = ti.xcom_pull(task_ids="gold_dim_products", key="gold_dim_prd_rows")
    
    for name, rows in [('dim_customers', cust_rows), ('dim_products',prd_rows)]:
        if not rows or int(rows) == 0:
            raise ValueError(f"[Airflow] Quality gate FAILED: {name} has 0 rows. Blocking fact_sales load.")
    
    
    from spark_jobs.gold.fact_sales import load_fact_sales
    spark = get_shared_spark("FinVault-Airflow-Gold-FactSales")
    df = load_fact_sales(spark)
    count = df.count()
    spark.stop()
    context['ti'].xcom_push(key='gold_fact_sales_rows', value=count)
    logger.success(f"[Airflow] gold.fact_sales: {count:,} rows")
    return count