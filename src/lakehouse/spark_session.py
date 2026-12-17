import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from lakehouse import config


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.session.timeZone", "UTC")
    )
    packages = []

    if config.ROOT.startswith("s3a://"):
        packages.append("org.apache.hadoop:hadoop-aws:3.3.4")
        builder = builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        if config.S3_ENDPOINT:  # Silo/MinIO local ; vide = vrai AWS S3
            builder = builder.config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
            if config.S3_ENDPOINT.startswith("http://"):
                builder = (
                    builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
                    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                )
        if config.S3_ACCESS_KEY and config.S3_SECRET_KEY:
            builder = (
                builder.config("spark.hadoop.fs.s3a.access.key", config.S3_ACCESS_KEY)
                .config("spark.hadoop.fs.s3a.secret.key", config.S3_SECRET_KEY)
            )

    elif config.ROOT.startswith("abfss://"):
        packages.append("org.apache.hadoop:hadoop-azure:3.3.4")
        account = config.AZURE_STORAGE_ACCOUNT
        builder = builder.config(
            f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net",
            config.AZURE_STORAGE_KEY,
        )

    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()