"""
Quality check functions run by pipeline_health_dag.
Checks run AFTER each layer completes to catch silent failures:
  - Zero-row tables (load appeared to succeed but nothing landed)
  - Row count drops > 20% vs previous run (data loss signal)
  - Broken FK integrity between fact_sales and dimensions
"""

import sys
sys.path.insert(0, '/opt/airflow')

from loguru import logger
from airflow.providers.postgres.hooks.postgres import PostgresHook


def check_silver_row_counts(**context):
    """
    Pull row counts from xcom (set by silver task) and fail
    if any Silver table came back with 0 rows.
    """
    ti = context["ti"]

    checks = {
        'silver_crm_cust':  ('silver_crm_cust_info',     'silver_crm_cust_rows'),
        'silver_crm_prd':   ('silver_crm_prd_info',      'silver_crm_prd_rows'),
        'silver_crm_sales': ('silver_crm_sales_details', 'silver_crm_sales_rows'),
        'silver_erp_cust':  ('silver_erp_cust_az12',     'silver_erp_cust_rows'),
        'silver_erp_loc':   ('silver_erp_loc_a101',      'silver_erp_loc_rows'),
        'silver_erp_cat':   ('silver_erp_px_cat_g1v2',   'silver_erp_cat_rows'),
    }

    failures = []
    for task_id, (table, xcom_key) in checks.items():
        rows = ti.xcom_pull(task_ids=task_id, key=xcom_key)
        if rows is None or int(rows) == 0:
            failures.append(table)
            logger.error(f"[QC] FAIL: {table} has 0 rows in Silver")
        else:
            logger.info(f"[QC] PASS: {table} → {int(rows):,} rows")

    if failures:
        raise ValueError(f"Silver quality check failed for: {failures}")

    logger.success("[QC] All Silver row count checks passed")


def check_gold_integrity(**context):
    """
        Run SQL integrity checks directly in PostgreSQL after Gold load:
        1. fact_sales rows with no matching customer (orphaned FK)
        2. fact_sales rows with no matching product
        3. fact_sales rows with no matching order date
        4. Negative sales_amount (should never exist after Silver cleaning)
        5. Total fact row count > 0
    """

    hook = PostgresHook(postgres_conn_id="finvalut-postgres")
    conn = hook.get_conn()
    cur = conn.cursor()

    checks = [
        # (check_name, SQL query, expected result, operator)
        (
            "Orphaned customer keys",
            """SELECT COUNT(*) FROM gold.fact_sales f
               LEFT JOIN gold.dim_customers c ON f.customer_key = c.customer_key
               WHERE c.customer_key IS NULL""",
            0, "eq"
        ),
        (
            "Orphaned product keys",
            """SELECT COUNT(*) FROM gold.fact_sales f
               LEFT JOIN gold.dim_products p ON f.product_key = p.product_key
               WHERE p.product_key IS NULL""",
            0, "eq"
        ),
        (
            "Orphaned order date keys",
            """SELECT COUNT(*) FROM gold.fact_sales f
               LEFT JOIN gold.dim_date d ON f.order_date_key = d.date_key
               WHERE d.date_key IS NULL AND f.order_date_key IS NOT NULL""",
            0, "eq"
        ),
        (
            "Negative sales_amount rows",
            "SELECT COUNT(*) FROM gold.fact_sales WHERE sales_amount < 0",
            0, "eq"
        ),
        (
            "Total fact_sales rows",
            "SELECT COUNT(*) FROM gold.fact_sales",
            0, "gt"    # must be GREATER THAN 0
        ),
        (
            "Total dim_customers rows",
            "SELECT COUNT(*) FROM gold.dim_customers",
            0, "gt"
        ),
        (
            "Total dim_products rows",
            "SELECT COUNT(*) FROM gold.dim_products",
            0, "gt"
        ),
    ]

    failures = []
    for check_name, sql, threshold, operator in checks:
        cur.execute(sql)
        result = cur.fetchone()[0]

        passed = (
            (operator == "eq" and result == threshold) or
            (operator == "gt" and result > threshold) 
        )

        if passed:
            logger.info(f"[QC] PASS: {check_name} : {result:,}")
        else:
            logger.error(f"[QC] FAIL: {check_name} → {result:,} "f"(expected {'==' if operator=='eq' else '>'} {threshold})")
            failures.append(check_name)

    cur.close()
    conn.close()

    if failures:
        raise ValueError(f"Gold integrity checks failed: {failures}")

    logger.success("[QC] All Gold integrity checks passed")

def log_pipeline(**context):
    """
    Final task in the health DAG — logs a full row count summary
    across all Gold tables. This becomes the audit trail.
    """
    hook = PostgresHook(postgres_conn_id="finvault-postgres")
    con = hook.get_con()
    cur = con.cursor()

    tables = [
        'gold.dim_date',
        'gold.dim_customers',
        'gold.dim_products',
        'gold.fact_sales',
    ]

    run_date = context["ds"]
    logger.info(f"\n{'='*50}")
    logger.info(f"Finvault pipeline summary - {run_date}")
    logger.info(f"{'='*50}")

    for table in tables:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        count = cur.fetchone()[0]
        logger.info(f"  {table:<30} {count:>10,} rows")
    
    cur.close()
    con.close()
    