"""Payout reconciliation pipeline.

Every function takes and returns DataFrames (or writes one Delta table), so the same code runs
in pytest on a laptop, in GitHub Actions, and in a Databricks notebook.

Assumes the Spark session time zone is UTC (`spark.sql.session.timeZone = UTC`), because payout
days are UTC dates. The notebook and the test fixture both set it.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType, TimestampType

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

def validate_events(events: DataFrame, merchants: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split events into (valid, quarantined). Quarantined rows get a `quarantine_reason`.

    Two checks:
    - missing_required_field: any schema field is null. With an explicit schema, Spark doesn't
      throw on bad input; it sets the field it can't parse to null (bad date, non-numeric amount,
      missing field, broken JSON line). So one null check catches most malformed records.
    - unknown_merchant: the row is well formed but its merchant isn't in merchants.csv.

    Quarantine and continue: one bad record doesn't block payouts for every other merchant.
    Quarantined events never reach silver, so once the data or config is fixed, the next run
    picks them up from bronze and the MERGE inserts them.
    """
    required = [f.name for f in EVENT_SCHEMA.fields]
    any_null = F.lit(False)
    for name in required:
        any_null = any_null | F.col(name).isNull()

    known = merchants.select("merchant_id").distinct().withColumn("_known", F.lit(True))
    checked = events.join(F.broadcast(known), "merchant_id", "left").withColumn(
        "quarantine_reason",
        F.when(any_null, F.lit("missing_required_field"))
        .when(F.col("_known").isNull(), F.lit("unknown_merchant")),
    ).drop("_known")

    valid = checked.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    quarantined = checked.filter(F.col("quarantine_reason").isNotNull())
    return valid, quarantined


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


# ---------- gold ----------

MERCHANT_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType()),
        StructField("name", StringType()),
        StructField("fee_bps", LongType()),
        StructField("fixed_fee", LongType()),
    ]
)


def read_merchants(spark: SparkSession, path: str) -> DataFrame:
    """Merchant fee settings: fee_bps (290 = 2.9%) and fixed_fee in USD cents."""
    return spark.read.schema(MERCHANT_SCHEMA).csv(path, header=True)


def charge_fee(amount: str = "amount", fee_bps: str = "fee_bps", fixed_fee: str = "fixed_fee"):
    """Rule 2: round_half_up(amount * fee_bps / 10000) + fixed_fee, in integer cents.

    Round half up with integers only: add half the divisor (5000), then integer-divide.
    e.g. 2500 cents at 290 bps = 72.5 -> (725000 + 5000) div 10000 = 73.
    Valid because amounts are always positive. No floats and no division into a double.
    """
    return F.expr(f"({amount} * {fee_bps} + 5000) div 10000 + {fixed_fee}")


def expected_payouts(silver: DataFrame, merchants: DataFrame) -> DataFrame:
    """Gold: what each merchant should be paid per day (rules 2-4).

    merchants is tiny (50 rows), so it is broadcast: Spark copies it to every executor and
    joins locally, instead of shuffling the large events table across the cluster.
    Inner join is safe here: validate_events() already quarantined unknown merchants,
    so every silver event has a match.
    """
    fees = merchants.select("merchant_id", "fee_bps", "fixed_fee")
    is_charge = F.col("event_type") == "charge.succeeded"
    is_refund = F.col("event_type") == "charge.refunded"

    priced = silver.join(F.broadcast(fees), "merchant_id", "inner").withColumn(
        "fee",
        F.when(is_charge, charge_fee()).otherwise(F.lit(0)),  # fees are not returned on refunds
    )

    return (
        priced.groupBy("payout_date", "merchant_id")
        .agg(
            F.sum(F.when(is_charge, F.col("amount")).otherwise(0)).alias("gross"),
            F.sum(F.when(is_refund, F.col("amount")).otherwise(0)).alias("refunds"),
            F.sum("fee").alias("fees"),
        )
        .withColumn("net_payout", F.col("gross") - F.col("refunds") - F.col("fees"))
    )


# ---------- reconciliation ----------

REPORT_SCHEMA = StructType(
    [
        StructField("payout_date", DateType()),
        StructField("merchant_id", StringType()),
        StructField("gross", LongType()),
        StructField("refunds", LongType()),
        StructField("fees", LongType()),
        StructField("net_payout", LongType()),
    ]
)


def read_settlement_reports(spark: SparkSession, path: str) -> DataFrame:
    """What the processor says it paid: one row per merchant per payout day."""
    return spark.read.schema(REPORT_SCHEMA).csv(path, header=True)


RECONCILE_SQL = """
SELECT
    COALESCE(e.payout_date, r.payout_date) AS payout_date,
    COALESCE(e.merchant_id, r.merchant_id) AS merchant_id,

    e.net_payout AS expected_net,
    r.net_payout AS reported_net,
    COALESCE(r.net_payout, 0) - COALESCE(e.net_payout, 0) AS variance,

    CASE
        WHEN r.merchant_id IS NULL THEN 'missing_in_report'
        WHEN e.merchant_id IS NULL THEN 'unexpected_in_report'
        WHEN e.gross = r.gross AND e.refunds = r.refunds
         AND e.fees = r.fees AND e.net_payout = r.net_payout THEN 'matched'
        ELSE 'amount_mismatch'
    END AS variance_reason,

    -- which components differ, e.g. 'refunds, net_payout' (concat_ws skips the NULLs)
    CONCAT_WS(', ',
        CASE WHEN e.gross      <> r.gross      THEN 'gross'      END,
        CASE WHEN e.refunds    <> r.refunds    THEN 'refunds'    END,
        CASE WHEN e.fees       <> r.fees       THEN 'fees'       END,
        CASE WHEN e.net_payout <> r.net_payout THEN 'net_payout' END
    ) AS mismatched_fields,

    e.gross AS expected_gross,     r.gross AS reported_gross,
    e.refunds AS expected_refunds, r.refunds AS reported_refunds,
    e.fees AS expected_fees,       r.fees AS reported_fees

FROM expected_payouts_v AS e
FULL OUTER JOIN settlement_reports_v AS r
    ON  e.payout_date = r.payout_date
    AND e.merchant_id = r.merchant_id
"""


def reconcile(spark: SparkSession, expected: DataFrame, reported: DataFrame) -> DataFrame:
    """Compare expected payouts with the settlement report, one row per merchant per day.

    Written in Spark SQL so analysts and QA can read the rules. FULL OUTER JOIN keeps rows that
    exist on only one side: those are the missing_in_report / unexpected_in_report cases that an
    inner join would silently drop. variance = reported - expected (positive = overpaid).

    Temp views give the DataFrames names the SQL can refer to. They exist only in this Spark
    session and store no data.
    """
    expected.createOrReplaceTempView("expected_payouts_v")
    reported.createOrReplaceTempView("settlement_reports_v")
    return spark.sql(RECONCILE_SQL)
