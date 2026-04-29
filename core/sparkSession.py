import os
from pyspark.sql import SparkSession
from core.config import settings

def get_shared_spark(name : str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(name)
        .config("spark.jars", "/opt/spark/jars/postgresql-42.7.3.jar")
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
        .config("spark.driver.host", "finvault-airflow")
        .config("spark.driver.port", "7077")
        .getOrCreate()
    )

def get_pg_properties() -> dict:
    """PostgreSQL JDBC connection properties for df.write.jdbc()"""
    return {
        "url": (
            f"jdbc:postgresql://"
            f"{settings.POSTGRES_HOST}:"
            f"{settings.POSTGRES_PORT}/"
            f"{settings.POSTGRES_DB}"
        ),
        "properties": {
            "user":     settings.POSTGRES_USER,
            "password": settings.POSTGRES_PASSWORD,
            "driver":   "org.postgresql.Driver",
        }
    }