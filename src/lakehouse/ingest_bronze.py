import argparse
import os
import tempfile
import time
import urllib.request

from lakehouse import config
from lakehouse.metrics import track
from lakehouse.spark_session import get_spark
from lakehouse.transformations import conform_bronze


def download(month: str, retries: int = 3) -> str:
    url = f"{config.TLC_BASE_URL}/yellow_tripdata_{month}.parquet"
    dest = os.path.join(tempfile.mkdtemp(), f"yellow_tripdata_{month}.parquet")
    for attempt in range(1, retries + 1):
        try:
            urllib.request.urlretrieve(url, dest)
            return dest
        except Exception:
            if attempt == retries:
                raise
            time.sleep(5 * attempt)
    return dest


def run(month: str) -> None:
    spark = get_spark(f"bronze_{month}")
    with track(spark, "ingest_bronze", month) as m:
        local = download(month)
        raw = spark.read.parquet(local)
        m["rows_in"] = raw.count()
        df = conform_bronze(raw, month, f"yellow_tripdata_{month}.parquet")
        (df.write.format("delta").mode("overwrite")
            .option("replaceWhere", f"source_month = '{month}'")  # idempotent par mois
            .partitionBy("source_month")
            .save(config.BRONZE_TRIPS))
        m["rows_out"] = m["rows_in"]
        os.remove(local)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month", required=True, help="YYYY-MM")
    run(p.parse_args().month)
