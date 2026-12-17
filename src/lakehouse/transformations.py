"""Fonctions pures DataFrame -> DataFrame (testables sans Delta ni S3)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Schéma cible Bronze : le schéma des fichiers TLC dérive d'un mois à l'autre
# (types, casse de Airport_fee...), on le fige donc explicitement.
TARGET_SCHEMA = [
    ("VendorID", "long"),
    ("tpep_pickup_datetime", "timestamp"),
    ("tpep_dropoff_datetime", "timestamp"),
    ("passenger_count", "long"),
    ("trip_distance", "double"),
    ("RatecodeID", "long"),
    ("store_and_fwd_flag", "string"),
    ("PULocationID", "long"),
    ("DOLocationID", "long"),
    ("payment_type", "long"),
    ("fare_amount", "double"),
    ("extra", "double"),
    ("mta_tax", "double"),
    ("tip_amount", "double"),
    ("tolls_amount", "double"),
    ("improvement_surcharge", "double"),
    ("total_amount", "double"),
    ("congestion_surcharge", "double"),
    ("Airport_fee", "double"),
]


def conform_bronze(df: DataFrame, source_month: str, source_file: str) -> DataFrame:
    lookup = {c.lower(): c for c in df.columns}
    cols = []
    for name, dtype in TARGET_SCHEMA:
        src = lookup.get(name.lower())
        expr = F.col(f"`{src}`") if src else F.lit(None)
        cols.append(expr.cast(dtype).alias(name))
    return (
        df.select(*cols)
        .withColumn("source_month", F.lit(source_month))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("ingested_at", F.current_timestamp())
    )


def split_valid_rejected(df: DataFrame, year_month: str) -> tuple[DataFrame, DataFrame]:
    """Retourne (lignes valides, lignes rejetées avec reject_reason)."""
    pu = F.col("tpep_pickup_datetime")
    do = F.col("tpep_dropoff_datetime")
    minutes = (F.unix_timestamp(do) - F.unix_timestamp(pu)) / 60
    dist = F.col("trip_distance")
    fare = F.col("fare_amount")
    total = F.col("total_amount")
    pax = F.col("passenger_count")

    reason = (
        F.when(pu.isNull() | do.isNull(), "null_timestamp")
        .when(minutes <= 0, "non_positive_duration")
        .when(minutes > 720, "duration_over_12h")
        .when(F.date_format(pu, "yyyy-MM") != F.lit(year_month), "pickup_outside_file_month")
        .when(dist.isNull() | (dist <= 0) | (dist > 200), "invalid_distance")
        .when(fare.isNull() | (fare <= 0), "non_positive_fare")
        .when(total.isNull() | (total <= 0), "non_positive_total")
        .when(pax.isNull(), "null_passenger_count")
        .when((pax < 1) | (pax > 8), "invalid_passenger_count")
        .when(F.col("PULocationID").isNull() | F.col("DOLocationID").isNull(), "null_location")
    )
    tagged = df.withColumn("reject_reason", reason)
    valid = tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected = tagged.filter(F.col("reject_reason").isNotNull())
    return valid, rejected


def build_silver(valid: DataFrame) -> DataFrame:
    pu = F.col("tpep_pickup_datetime")
    return (
        valid.withColumn(
            "trip_id",
            F.sha2(F.concat_ws(
                "|", "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
                "PULocationID", "DOLocationID", "total_amount"), 256),
        )
        .dropDuplicates(["trip_id"])
        .withColumn(
            "trip_minutes",
            F.round((F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp(pu)) / 60, 2),
        )
        .withColumn("pickup_date", F.to_date(pu))
        .withColumn("pickup_hour", F.hour(pu))
        .withColumn("year_month", F.date_format(pu, "yyyy-MM"))
        .withColumn("tip_pct", F.when(F.col("fare_amount") > 0, F.col("tip_amount") / F.col("fare_amount")))
    )


def daily_zone_metrics(silver: DataFrame, zones: DataFrame) -> DataFrame:
    z = F.broadcast(zones.select(
        F.col("LocationID").cast("long").alias("PULocationID"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
    ))
    return (
        silver.join(z, "PULocationID", "left")
        .groupBy("year_month", "pickup_date", "PULocationID", "pickup_borough", "pickup_zone")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
            F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"),
            F.round(F.avg("tip_pct"), 4).alias("avg_tip_pct"),
        )
    )


def hourly_demand(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("day_of_week", F.dayofweek("pickup_date"))
        .groupBy("year_month", "day_of_week", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
        )
    )
