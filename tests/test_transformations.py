from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from lakehouse.transformations import build_silver, hourly_demand, split_valid_rejected


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


COLS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
        "trip_distance", "PULocationID", "DOLocationID", "fare_amount", "tip_amount", "total_amount"]


def row(pu, do, pax=1, dist=2.0, fare=10.0, total=12.0, tip=2.0, vendor=1):
    return (vendor, pu, do, pax, dist, 100, 200, fare, tip, total)


def test_rules_assign_reject_reasons(spark):
    ok = (datetime(2024, 1, 5, 10, 0), datetime(2024, 1, 5, 10, 20))
    df = spark.createDataFrame([
        row(*ok),
        row(datetime(2024, 1, 5, 10, 20), datetime(2024, 1, 5, 10, 0)),
        row(datetime(2023, 12, 31, 23, 0), datetime(2023, 12, 31, 23, 30)),
        row(*ok, fare=0.0),
        row(*ok, dist=500.0),
        row(*ok, pax=0),
    ], COLS)
    valid, rejected = split_valid_rejected(df, "2024-01")
    reasons = {r["reject_reason"] for r in rejected.collect()}
    assert valid.count() == 1
    assert reasons == {"non_positive_duration", "pickup_outside_file_month",
                       "non_positive_fare", "invalid_distance", "invalid_passenger_count"}


def test_silver_deduplicates_and_derives_columns(spark):
    pu, do = datetime(2024, 1, 5, 10, 0), datetime(2024, 1, 5, 10, 30)
    df = spark.createDataFrame([row(pu, do), row(pu, do)], COLS)
    silver = build_silver(df)
    r = silver.collect()
    assert len(r) == 1
    assert r[0]["trip_minutes"] == 30.0
    assert r[0]["year_month"] == "2024-01"
    assert r[0]["pickup_hour"] == 10
    assert abs(r[0]["tip_pct"] - 0.2) < 1e-9


def test_hourly_demand_counts(spark):
    pu, do = datetime(2024, 1, 5, 10, 0), datetime(2024, 1, 5, 10, 30)
    silver = build_silver(spark.createDataFrame(
        [row(pu, do), row(pu, do, vendor=2)], COLS))
    out = hourly_demand(silver).collect()
    assert out[0]["trips"] == 2
