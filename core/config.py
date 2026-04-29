from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
        -- Centralized configuration for the Enviroment variables

        Config Schema : typed configuration model
            DATABASE_URL: str
            APP_ENV: str = "development"
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # PostgreSQL
    POSTGRES_USER : str = "finvault"
    POSTGRES_PASSWORD : str = "finvault123"
    POSTGRES_DB : str = "finvault_dwh"
    POSTGRES_HOST : str = "postgres"
    POSTGRES_PORT : int = 5432

    # MinIO
    MINIO_ROOT_USER : str = "minioadmin"         
    MINIO_ROOT_PASSWORD : str = "minioadmin123"
    MINIO_ENDPOINT : str = "http://minio:9000"
    MINIO_BUCKET_BRONZE : str = "finvault-bronze"
    MINIO_BUCKET_SILVER : str = "finvault-silver"
    MINIO_BUCKET_GOLD : str = "finvault-gold"

    # Airflow
    AIRFLOW_ADMIN_USER : str = "admin"
    AIRFLOW_ADMIN_PASSWORD : str = "admin123"
    AIRFLOW__CORE__FERNET_KEY : str = ""
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN : str = ""

    # Superset
    SUPERSET_ADMIN_USER : str = "admin"
    SUPERSET_ADMIN_PASSWORD : str = "admin123"
    SUPERSET_SECRET_KEY : str = ""

settings=Settings()