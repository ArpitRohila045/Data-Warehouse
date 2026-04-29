"""
FinVault main pipeline DAG.

Schedule: daily at 06:00 UTC
  - Runs after source systems have exported their files overnight
  - Completes before business hours so analysts have fresh data by morning

Retry policy: 2 retries with 5-minute delay, handles transient MinIO/Spark issues
catchup=False: don't backfill historical runs on first deployment.

Task dependency graph:
  ingest_bronze
      |                   (run all 6 silver tasks in PARALLEL)
  silver_crm_cust_info  ─
  silver_crm_prd_info   ─
  silver_crm_sales_det  ─ -> silver_quality_gate -> gold_dim_date
  silver_erp_cust_az12  ─                              |
  silver_erp_loc_a101   ─                           gold_dim_customers
  silver_erp_px_cat     ─                           gold_dim_products
                                                       |     (both done)
                                                    gold_fact_sales
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

from helpers.bronze_tasks import run_bronze_ingestion
from helpers.silver_task import (
    silver_crm_cust_info,
    silver_crm_prd_info,
    silver_crm_sales_details,
    silver_erp_cust_az12,
    silver_erp_loc_a101,
    silver_erp_px_cat_g1v2,
)

from helpers.gold_task import (
    gold_dim_customers,
    gold_dim_products,
    gold_fact_sales,
)

from helpers.quality_checks import check_silver_row_counts

default_args = {
    "owner" : "finvault",
    "depends_on_past" : False,  #each run is independent
    "email_on_failure" : False,
    "email_on_retry" : False,
    "retires" : 2,
    "retry_delay" : timedelta(minutes=5),
    "execution_timeout" : timedelta(hours=2)
}

with DAG(
    dag_id="finvault_main_pipeline",
    description="FinVault full ETL: Bronze → Silver (parallel) → Gold",
    default_args=default_args,
    schedule_interval="0 6 * * *",     # daily at 06:00 UTC
    start_date=datetime(2026, 4, 1),
    catchup=False,                     # don't run for past dates on deploy
    max_active_runs=1,                 # never run two or more pipeline instances at once
    tags=["finvault", "etl", "bronze", "silver", "gold"],
) as dag: 
    
    # -- Task 1: Bronze ingestion 
    # Single task — all 6 tables ingested in one Python call.
    # Fails fast if any CSV is missing.
    t_bronze = PythonOperator(
        task_id="ingest_bronze",
        python_callable=run_bronze_ingestion,
    )

    # -- Tasks 2–7: Silver cleaning (PARALLEL)
    # These 6 tasks have no dependency on each other — only on Bronze.
    # Airflow runs them in parallel (up to max_active_tasks limit).
    # On a local machine with local[*] Spark, they'll run concurrently
    # on separate threads sharing the same CPU cores.
    t_silver_crm_cust = PythonOperator(task_id="silver_crm_cust_info", python_callable=silver_crm_cust_info)
    t_silver_crm_prd = PythonOperator(task_id="silver_crm_prd_info", python_callable=silver_crm_prd_info)
    t_silver_crm_sales = PythonOperator(task_id="silver_crm_sales_details", python_callable=silver_crm_sales_details)
    t_silver_erp_cust = PythonOperator(task_id="silver_erp_cust_az12", python_callable=silver_erp_cust_az12)
    t_silver_erp_loc = PythonOperator(task_id="silver_erp_loc_a101", python_callable=silver_erp_loc_a101)
    t_silver_erp_cat = PythonOperator(task_id="silver_erp_px_cat_g1v2", python_callable=silver_erp_px_cat_g1v2)

    all_silver_tasks = [
        t_silver_crm_cust, t_silver_crm_prd, t_silver_crm_sales,
        t_silver_erp_cust, t_silver_erp_loc, t_silver_erp_cat,
    ]

    
    # -- Task 8: Silver quality gate 
    # Checks all 6 Silver tables returned > 0 rows before allowing Gold to run.
    # If this fails, the Gold tasks never start — protecting the warehouse
    # from being overwritten with empty data.
    silver_quality_gate = PythonOperator(task_id="silver_quality_gate", python_callable=check_silver_row_counts)


    # Tasks 9–11: Gold dimensions (sequential) 
    # dim_date has no Silver dependency — it's generated from Python.
    # dim_customers and dim_products read from Silver MinIO.
    # All 3 must complete before fact_sales starts.
    t_gold_cust = PythonOperator(task_id="glod_dim_cust", python_callable=gold_dim_customers)
    t_gold_prd = PythonOperator(task_id="glod_dim_prd", python_callable=gold_dim_products)

    # -- Task 12: fact_sales
    # Reads surrogate keys from all 3 dimensions already loaded in PostgreSQL.
    # Internal quality gate confirms dim row counts > 0 before writing.
    t_gold_fact = PythonOperator(task_id="glod_dim_sales", python_callable=gold_fact_sales)


    # Dependency graph
    t_bronze >> all_silver_tasks

    # silver quality gate 
    all_silver_tasks >> silver_quality_gate

    # gold layer
    silver_quality_gate >> [t_gold_cust, t_gold_prd]
    
    [t_gold_cust, t_gold_prd] >> t_gold_fact

