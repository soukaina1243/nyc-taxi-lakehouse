from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.spark_session import get_spark

spark = get_spark("report")
m = spark.read.format("delta").load(config.RUN_METRICS)
w = Window.partitionBy("job", "month").orderBy(F.col("run_at").desc())
latest = (m.filter("status = 'success' and month is not null")
          .withColumn("rn", F.row_number().over(w)).filter("rn = 1"))

print("REPORT --- Totaux par job (dernier run réussi de chaque mois)")
(latest.groupBy("job").agg(
    F.count("*").alias("mois"),
    F.sum("rows_in").alias("rows_in"),
    F.sum("rows_out").alias("rows_out"),
    F.sum("rows_rejected").alias("rows_rejected"),
    F.round(F.sum("duration_s") / 60, 1).alias("minutes_total"),
).show(truncate=False))

bronze = latest.filter("job = 'ingest_bronze'").agg(F.sum("rows_out")).collect()[0][0]
rej = latest.filter("job = 'bronze_to_silver'").agg(F.sum("rows_rejected")).collect()[0][0]
print(f"REPORT Bronze total = {bronze:,} | rejetées = {rej:,} | taux de rejet = {100 * rej / bronze:.2f} %")

print("REPORT --- Rejets par motif")
q = spark.read.format("delta").load(config.QUARANTINE_TRIPS)
(q.groupBy("reject_reason").count()
  .withColumn("pct_des_rejets", F.round(100 * F.col("count") / rej, 1))
  .orderBy(F.col("count").desc()).show(truncate=False))
