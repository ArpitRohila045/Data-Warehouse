
"""
Bronze task helpers.
Each function is called by a PythonOperator in the DAG.
They use Airflow's context (ti = task instance) to push/pull
values through XCom — Airflow's inter-task communication system."""

import sys
import os
sys.path.insert(0, '/opt/airflow')   # add project root to path inside container

from loguru import logger


def run_bronze_ingestion(**context):
    """
    Airflow task: ingest all 6 CSV sources to MinIO Bronze.

    context['ds'] is Airflow's execution date string (YYYY-MM-DD).
    We pass it to the ingestion script so Bronze files are partitioned
    by the DAG run date, not the wall-clock date. This is critical for
    backfilling — if you rerun a past date, data lands in the correct partition.

    XCom push: total row count ingested, used by health check DAG.
    """
                              
    run_date = context['ds']      # Airflow logical execution date e.g. '2024-01-15'
    logger.info(f"[Airflow] Bronze ingestion for date: {run_date}")

    from ingestion.ingest_bronze import run_bronze_ingestion
    results = run_bronze_ingestion(run_date=run_date)

    total_rows = sum(r.get('rows', 0) for r in results)
    failed = [r['table'] for r in results if r.get('status') != 'SUCCESS']

    if failed:
        raise ValueError(f"Bronze ingestion failed for: {failed}")

    # Push total row count to XCom so downstream tasks can check it
    context['ti'].xcom_push(key='bronze_total_rows', value=total_rows)
    logger.success(f"[Airflow] Bronze complete: {total_rows:,} rows ingested")
    return 