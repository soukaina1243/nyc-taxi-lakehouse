import os
import tempfile
import urllib.request

from lakehouse import config
from lakehouse.metrics import track
from lakehouse.spark_session import get_spark


def run() -> None:
    spark = get_spark("load_zones")
    with track(spark, "load_zones") as m:
        tmp = os.path.join(tempfile.mkdtemp(), "taxi_zone_lookup.csv")
        urllib.request.urlretrieve(config.ZONES_URL, tmp)
        df = spark.read.csv(tmp, header=True)
        m["rows_in"] = m["rows_out"] = df.count()
        df.write.format("delta").mode("overwrite").save(config.BRONZE_ZONES)
        os.remove(tmp)


if __name__ == "__main__":
    run()
