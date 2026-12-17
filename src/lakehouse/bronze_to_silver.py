import argparse

from pyspark import StorageLevel
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.metrics import track
from lakehouse.spark_session import get_spark
from lakehouse.transformations import build_silver, split_valid_rejected


def run(month: str) -> None:
    spark = get_spark(f"silver_{month}")
    with track(spark, "bronze_to_silver", month) as m:
        bronze = (spark.read.format("delta").load(config.BRONZE_TRIPS)
                  .filter(F.col("source_month") == month)
                  .persist(StorageLevel.MEMORY_AND_DISK))
        m["rows_in"] = bronze.count()

        valid, rejected = split_valid_rejected(bronze, month)

        silver = build_silver(valid)
        (silver.write.format("delta").mode("overwrite")
            .option("replaceWhere", f"year_month = '{month}'")
            .partitionBy("year_month")
            .save(config.SILVER_TRIPS))

        (rejected.write.format("delta").mode("overwrite")
            .option("replaceWhere", f"source_month = '{month}'")
            .partitionBy("source_month")
            .save(config.QUARANTINE_TRIPS))

        m["rows_out"] = (spark.read.format("delta").load(config.SILVER_TRIPS)
                         .filter(F.col("year_month") == month).count())
        m["rows_rejected"] = (spark.read.format("delta").load(config.QUARANTINE_TRIPS)
                              .filter(F.col("source_month") == month).count())
        bronze.unpersist()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month", required=True, help="YYYY-MM")
    run(p.parse_args().month)
