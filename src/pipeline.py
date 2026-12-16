"""Payout reconciliation pipeline.

Every function takes and returns DataFrames (or writes one Delta table), so the same code runs
in pytest on a laptop, in GitHub Actions, and in a Databricks notebook.

Assumes the Spark session time zone is UTC (`spark.sql.session.timeZone = UTC`), because payout
days are UTC dates. The notebook and the test fixture both set it.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

# Explicit schema: Spark doesn't have to guess types, and a malformed feed fails loudly.
EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("charge_id", StringType()),
        StructField("merchant_id", StringType()),
        StructField("amount", LongType()),
        StructField("currency", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("delivered_at", TimestampType()),
    ]
)

SILVER_COLUMNS = [f.name for f in EVENT_SCHEMA.fields] + ["payout_date"]

COLUMN_COMMENTS = {
    "event_id": "Unique per event, not per delivery. Dedup key.",
    "amount": "USD cents (integer)",
    "event_ts": "When the event happened (UTC). Decides the payout day.",
    "delivered_at": "When we received it (UTC). Used only to pick the first delivery.",
    "payout_date": "UTC date of event_ts",
}


# ---------- bronze ----------

def read_events(spark: SparkSession, path: str) -> DataFrame:
    """Bronze: read raw event files exactly as delivered, duplicates included.

    Adds `source_file` so any row can be traced back to the file it came from.
    """
    return (
        spark.read.schema(EVENT_SCHEMA)
        .json(path)
        .withColumn("source_file", F.col("_metadata.file_path"))
    )


# ---------- silver ----------

def dedup_events(events: DataFrame) -> DataFrame:
    """Keep one row per event_id: the earliest delivery.

    Window function: partition by event_id (one window per event), order each window by
    delivered_at, number the rows, keep row 1. Unlike dropDuplicates, this makes the choice
    of which copy survives explicit and the same on every run.
    """
    first_delivery = Window.partitionBy("event_id").orderBy(F.col("delivered_at").asc())
    return (
        events.withColumn("rn", F.row_number().over(first_delivery))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def add_payout_date(events: DataFrame) -> DataFrame:
    """Rule 1: an event belongs to the UTC date of event_ts (event time), not delivered_at."""
    return events.withColumn("payout_date", F.to_date("event_ts"))


def merge_into_silver(spark: SparkSession, batch: DataFrame, table_name: str) -> None:
    """Insert events that are not already in silver; skip the rest.

    Idempotent: running it again with the same batch changes nothing. The batch must already be
    deduplicated: MERGE fails if two source rows match the same target row.
    """
    batch = batch.select(*SILVER_COLUMNS)

    builder = DeltaTable.createIfNotExists(spark).tableName(table_name)
    for field in batch.schema.fields:
        builder = builder.addColumn(field.name, field.dataType, comment=COLUMN_COMMENTS.get(field.name))
    builder.execute()

    (
        DeltaTable.forName(spark, table_name).alias("t")
        .merge(batch.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
