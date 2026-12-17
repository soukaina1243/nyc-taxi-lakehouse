"""Chaque job écrit une ligne dans ops/run_metrics : durée, lignes in/out/rejetées.
Ces mesures servent à sourcer les chiffres du CV (aucun chiffre inventé)."""
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

from lakehouse import config

SCHEMA = StructType([
    StructField("job", StringType()),
    StructField("month", StringType()),
    StructField("status", StringType()),
    StructField("duration_s", DoubleType()),
    StructField("rows_in", LongType()),
    StructField("rows_out", LongType()),
    StructField("rows_rejected", LongType()),
    StructField("run_at", TimestampType()),
])


@contextmanager
def track(spark, job: str, month: str | None = None):
    info: dict = {}
    start = time.time()
    status = "success"
    try:
        yield info
    except Exception:
        status = "failed"
        raise
    finally:
        row = (
            job, month, status, round(time.time() - start, 2),
            info.get("rows_in"), info.get("rows_out"), info.get("rows_rejected"),
            datetime.now(timezone.utc).replace(tzinfo=None),
        )
        (spark.createDataFrame([row], SCHEMA)
            .write.format("delta").mode("append").save(config.RUN_METRICS))
