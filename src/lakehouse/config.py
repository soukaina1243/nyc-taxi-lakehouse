import os

ROOT = os.getenv("LAKEHOUSE_ROOT", "s3a://lakehouse").rstrip("/")

# Stockage S3-compatible (Silo/MinIO local, ou AWS S3 si S3_ENDPOINT est vide)
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")

# Azure Data Lake Storage Gen2 (si LAKEHOUSE_ROOT commence par abfss://)
AZURE_STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT", "")
AZURE_STORAGE_KEY = os.getenv("AZURE_STORAGE_KEY", "")

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def table_path(layer: str, table: str) -> str:
    return f"{ROOT}/{layer}/{table}"


BRONZE_TRIPS = table_path("bronze", "yellow_trips")
BRONZE_ZONES = table_path("bronze", "taxi_zones")
SILVER_TRIPS = table_path("silver", "yellow_trips")
QUARANTINE_TRIPS = table_path("silver", "yellow_trips_rejected")
GOLD_DAILY_ZONE = table_path("gold", "daily_zone_metrics")
GOLD_HOURLY = table_path("gold", "hourly_demand")
RUN_METRICS = table_path("ops", "run_metrics")
