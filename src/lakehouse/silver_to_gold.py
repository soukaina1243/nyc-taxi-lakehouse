import argparse

from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.metrics import track
from lakehouse.spark_session import get_spark
from lakehouse.transformations import daily_zone_metrics, hourly_demand


def run(month: str) -> None:
    spark = get_spark(f"gold_{month}")
    with track(spark, "silver_to_gold", month) as m:
        silver = (spark.read.format("delta").load(config.SILVER_TRIPS)
                  .filter(F.col("year_month") == month))
        zones = spark.read.format("delta").load(config.BRONZE_ZONES)

        m["rows_in"] = silver.count()
        daily = daily_zone_metrics(silver, zones)
        (daily.write.format("delta").mode("overwrite")
            .option("replaceWhere", f"year_month = '{month}'")
            .partitionBy("year_month").save(config.GOLD_DAILY_ZONE))

        hourly = hourly_demand(silver)
        (hourly.write.format("delta").mode("overwrite")
            .option("replaceWhere", f"year_month = '{month}'")
            .partitionBy("year_month").save(config.GOLD_HOURLY))

        m["rows_out"] = (spark.read.format("delta").load(config.GOLD_DAILY_ZONE)
                         .filter(F.col("year_month") == month).count())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month", required=True, help="YYYY-MM")
    run(p.parse_args().month)
