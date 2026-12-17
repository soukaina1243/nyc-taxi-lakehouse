"""Compaction + Z-ORDER de Silver. Mesure le temps d'une requête avant/après (voir README)."""
from delta.tables import DeltaTable

from lakehouse import config
from lakehouse.metrics import track
from lakehouse.spark_session import get_spark


def run() -> None:
    spark = get_spark("maintenance")
    with track(spark, "optimize_silver"):
        DeltaTable.forPath(spark, config.SILVER_TRIPS).optimize().executeZOrderBy("PULocationID")


if __name__ == "__main__":
    run()
