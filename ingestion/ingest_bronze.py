import os
import sys
import pandas as pd
from datetime import datetime, timezone
from minio import Minio
from minio.error import S3Error
from loguru import logger
from core.config import settings

import io

client = Minio(
    settings.MINIO_ENDPOINT.replace("http://", ""),
    access_key=settings.MINIO_ROOT_USER,
    secret_key=settings.MINIO_ROOT_PASSWORD,
    secure=False,
)

BRONZE_BUCKET = settings.MINIO_BUCKET_BRONZE

# ── Source table registry ───────────────────────────────────────────────────
# Maps each CSV file to its source system label.
# This is how we know where each Bronze file came from during Silver cleaning.
SOURCE_REGISTRY = {
    "crm_cust_info":     {"system": "CRM", "file": "data/raw/e_commerce/source_crm/cust_info.csv"},
    "crm_prd_info":      {"system": "CRM", "file": "data/raw/e_commerce/source_crm/prd_info.csv"},
    "crm_sales_details": {"system": "CRM", "file": "data/raw/e_commerce/source_crm/sales_details.csv"},
    "erp_cust_az12":     {"system": "ERP", "file": "data/raw/e_commerce/source_erp/CUST_AZ12.csv"},
    "erp_loc_a101":      {"system": "ERP", "file": "data/raw/e_commerce/source_erp/LOC_A101.csv"},
    "erp_px_cat_g1v2":   {"system": "ERP", "file": "data/raw/e_commerce/source_erp/PX_CAT_G1V2.csv"},
}


def ensure_bucket_exists(bucket: str):
    """Create bucket if it doesn't already exist."""
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        logger.info(f"Created bucket: {bucket}")
    else:
        logger.info(f"Bucket already exists: {bucket}")


def ingest_table_to_bronze(table_name : str, source_system : str, csv_path : str, run_date : str = None) -> dict:
    """
        Reads a single CSV and writes it as Parquet to MinIO Bronze bucket.

        Partition path: bronze/<table_name>/year=YYYY/month=MM/day=DD/
        This Hive-style partitioning allows Spark to do partition pruning
        when reading only a specific date's data — critical for large tables.

        Returns a summary dict for the validation report.
    """

    if run_date is None:
        run_date = datetime.today().strftime("%Y-%m-%d")
    
    year, month, day = run_date.split("-")

    # ── Step 1: Read CSV with all columns as string 
    # We read everything as string (dtype=str) because Bronze must preserve
    # the exact raw value — including the INT dates like "20101229" which
    # pandas would wrongly interpret as a number if we let it infer types.
    df = pd.read_csv(csv_path, dtype=str, encoding="utf-8")
    row_count = len(df)

    # ── Step 2: Add audit metadata columns 
    # These 3 columns are the only additions Bronze makes.
    # _ingested_at tells you exactly when this file was loaded.
    # _source_system and _source_table are used by Silver jobs to identify origin.
    df['_source_system']=source_system
    df['_source_table']=table_name
    df['_ingested_at']=datetime.now(timezone.utc)


    # ── Step 3: Convert DataFrame to Parquet bytes 
    # We write to an in-memory buffer first, then upload to MinIO.
    # This avoids writing temporary files to disk.
    parquet_buffer=io.BytesIO()
    df.to_parquet(parquet_buffer, index=False, compression="snappy", engine="pyarrow")
    parquet_buffer.seek(0)    
    file_size_bytes = parquet_buffer.getbuffer().nbytes


    # ── Step 4: Upload to MinIO with Hive partition path ────────────────────
    object_path = (
        f"{table_name}/"
        f"year={year}/month={month}/day={day}/"
        f"{table_name}_raw.parquet"
    )

    client.put_object(
        bucket_name=BRONZE_BUCKET,
        object_name=object_path,
        data=parquet_buffer,
        length=file_size_bytes,
        content_type="application/octet-stream",
    )


    logger.success(
        f"[{source_system}] {table_name}: "
        f"{row_count:,} rows → s3://{BRONZE_BUCKET}/{object_path} "
        f"({file_size_bytes / 1024:.1f} KB)"
    )

    return {
        "table":        table_name,
        "source":       source_system,
        "rows":         row_count,
        "columns":      len(df.columns) - 3,   # exclude the 3 metadata cols
        "size_kb":      round(file_size_bytes / 1024, 1),
        "minio_path":   f"s3://{BRONZE_BUCKET}/{object_path}",
        "status":       "SUCCESS",
    }


def run_bronze_ingestion(run_date : str = None):
    """
    Master ingestion function. Ingests all 6 source tables in one run.
    Continues on failure so one bad file doesn't block the others.
    """
    if run_date is None:
        run_date = datetime.today().strftime("%Y-%m-%d")

    logger.info("=" * 60)
    logger.info("  FinVault — Bronze Ingestion Start")
    logger.info(f"  Run date : {run_date}")
    logger.info("=" * 60)

    ensure_bucket_exists(BRONZE_BUCKET)

    results = []

    for table_name, meta in SOURCE_REGISTRY.items():
        # Check CSV exists before attempting ingest
        if not os.path.exists(meta["file"]):
            logger.error(f"File not found: {meta["file"]} - skipping {table_name}")
            results.append({
                "table":table_name,
                "source":meta["system"],
                "row":0,
                "size_kb":0,
                "status":"MISSING_FILE"
            })
            continue

        try:
            result=ingest_table_to_bronze(
                table_name=table_name,
                source_system=meta["system"],
                csv_path=meta["file"],
                run_date=run_date
            )
            results.append(result)
        except S3Error as e:
            logger.error(f"MinIO error for {table_name}: {e}")
            results.append({"table": table_name, "status": "MINIO_ERROR"})
        except Exception as e:
            logger.error(f"Unexpected error occured for {table_name} : {e}")
            results.append({"table":table_name, "status":f"Error:{e}"})
    
    return results


if __name__ == "__main__":
    run_date = sys.argv[0] if len(sys.argv) > 1 else None
    results = run_bronze_ingestion(run_date=run_date)

    print("\n" + "=" * 60)
    print(f"{'Table':<25} {'Source':<6} {'Rows':>8} {'KB':>8}  Status")
    print("-" * 60)
    for r in results:
        print(
            f"{r['table']:<25} {r.get('source',''):<6} "
            f"{r.get('rows', 0):>8,} {r.get('size_kb', 0):>8.1f}  {r['status']}"
        )
    print("=" * 60)