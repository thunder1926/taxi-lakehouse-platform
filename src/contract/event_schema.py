"""Versioned event field contract shared by the producer and Spark job."""

from __future__ import annotations

EVENT_FIELDS: tuple[tuple[str, str], ...] = (
    ("VendorID", "integer"),
    ("tpep_pickup_datetime", "string"),
    ("tpep_dropoff_datetime", "string"),
    ("passenger_count", "long"),
    ("trip_distance", "double"),
    ("RatecodeID", "long"),
    ("store_and_fwd_flag", "string"),
    ("PULocationID", "integer"),
    ("DOLocationID", "integer"),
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
    ("event_id", "string"),
    ("event_time", "string"),
    ("schema_version", "integer"),
)

SCHEMA_VERSION = 1
EVENT_FIELD_NAMES = tuple(name for name, _ in EVENT_FIELDS)
SPARK_TYPES = dict(EVENT_FIELDS)


def spark_schema():
    """Build the PySpark parsing schema from this module without host PySpark."""
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    types = {
        "double": DoubleType,
        "integer": IntegerType,
        "long": LongType,
        "string": StringType,
    }
    return StructType(
        [StructField(name, types[kind](), nullable=True) for name, kind in EVENT_FIELDS]
    )
