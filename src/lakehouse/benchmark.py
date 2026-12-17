import statistics
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.spark_session import get_spark

ZONE = 132  # JFK
RUNS = 3

spark = get_spark("benchmark")


def query(zone: int) -> float:
    df = spark.read.format("delta").load(config.SILVER_TRIPS)
    t = time.time()
    df.filter(F.col("PULocationID") == zone).agg(F.count("*"), F.sum("total_amount")).collect()
    return time.time() - t


def measure(label: str) -> None:
    query(1)  # échauffement (log Delta, connexions S3), non compté
    times = [query(ZONE) for _ in range(RUNS)]
    d = DeltaTable.forPath(spark, config.SILVER_TRIPS).detail().collect()[0]
    print(f"BENCH {label}: médiane={statistics.median(times):.2f}s "
          f"min={min(times):.2f}s max={max(times):.2f}s | fichiers={d['numFiles']} "
          f"taille={d['sizeInBytes'] / 1e9:.2f} Go")


measure("AVANT")
t = time.time()
DeltaTable.forPath(spark, config.SILVER_TRIPS).optimize().executeZOrderBy("PULocationID")
print(f"BENCH OPTIMIZE ZORDER terminé en {(time.time() - t) / 60:.1f} min")
measure("APRES")
