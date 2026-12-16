"""Step 2 tests: bronze read, dedup, payout date, MERGE into silver."""
import uuid
from datetime import date

from pyspark.sql import functions as F

from pipeline import EVENT_SCHEMA, add_payout_date, dedup_events, merge_into_silver, read_events


def make_events(spark, rows):
    """Build an events DataFrame from (event_id, event_ts, delivered_at) tuples.

    Everything else gets a fixed dummy value; these tests only care about ids and timestamps.
    """
    full = [
        (eid, "charge.succeeded", "ch_" + eid, "M001", 1000, "USD", ts, dl)
        for eid, ts, dl in rows
    ]
    as_strings = EVENT_SCHEMA.simpleString().replace("timestamp", "string")
    df = spark.createDataFrame(full, as_strings)
    return df.withColumn("event_ts", F.to_timestamp("event_ts")).withColumn(
        "delivered_at", F.to_timestamp("delivered_at")
    )


def utc_str(df, col):
    """Format a timestamp inside Spark (session time zone = UTC).

    Don't compare collected datetimes: .collect() converts timestamps to the laptop's local
    time zone, so the same test would pass in CI (UTC) and fail on a Mac in another zone.
    """
    return [r[0] for r in df.select(F.date_format(col, "yyyy-MM-dd HH:mm:ss")).collect()]


def silver(df):
    return add_payout_date(dedup_events(df))


def new_table_name():
    return "silver_" + uuid.uuid4().hex[:8]


# ---------- bronze ----------

def test_read_events_keeps_duplicates_and_parses_types(spark, data_dir):
    bronze = read_events(spark, str(data_dir / "events"))

    assert bronze.count() == 3154  # every delivery, duplicates included
    types = dict(bronze.dtypes)
    assert types["amount"] == "bigint"
    assert types["event_ts"] == "timestamp"
    assert bronze.filter(F.col("event_ts").isNull()).count() == 0  # all timestamps parsed


# ---------- dedup ----------

def test_dedup_keeps_one_row_per_event_id(spark):
    df = make_events(spark, [
        ("e1", "2026-12-03 10:00:00", "2026-12-03 10:01:00"),
        ("e1", "2026-12-03 10:00:00", "2026-12-04 09:00:00"),  # redelivery
        ("e2", "2026-12-03 11:00:00", "2026-12-03 11:01:00"),
    ])
    out = dedup_events(df)
    assert sorted(r.event_id for r in out.collect()) == ["e1", "e2"]


def test_dedup_keeps_earliest_delivery(spark):
    df = make_events(spark, [
        ("e1", "2026-12-03 10:00:00", "2026-12-05 01:00:00"),  # later copy listed first
        ("e1", "2026-12-03 10:00:00", "2026-12-03 10:01:00"),
    ])
    assert utc_str(dedup_events(df), "delivered_at") == ["2026-12-03 10:01:00"]


# ---------- payout date ----------

def test_payout_date_uses_event_ts_not_delivered_at(spark):
    # Happened just before midnight UTC on Dec 3, arrived after midnight on Dec 4.
    df = make_events(spark, [("e1", "2026-12-03 23:59:00", "2026-12-04 00:02:00")])
    [row] = add_payout_date(df).collect()
    assert row.payout_date == date(2026, 12, 3)


# ---------- MERGE ----------

def test_merge_is_idempotent(spark):
    table = new_table_name()
    batch = silver(make_events(spark, [
        ("e1", "2026-12-03 10:00:00", "2026-12-03 10:01:00"),
        ("e2", "2026-12-03 11:00:00", "2026-12-03 11:01:00"),
    ]))

    merge_into_silver(spark, batch, table)
    merge_into_silver(spark, batch, table)  # rerun

    assert spark.table(table).count() == 2


def test_merge_adds_late_event_without_duplicating(spark):
    table = new_table_name()
    day1 = silver(make_events(spark, [
        ("e1", "2026-12-03 10:00:00", "2026-12-03 10:01:00"),
    ]))
    # Next batch: a redelivery of e1, plus e2, which happened Dec 3 but arrived Dec 5.
    day2 = silver(make_events(spark, [
        ("e1", "2026-12-03 10:00:00", "2026-12-05 01:00:00"),
        ("e2", "2026-12-03 23:59:00", "2026-12-05 01:00:00"),
    ]))

    merge_into_silver(spark, day1, table)
    merge_into_silver(spark, day2, table)

    result = spark.table(table)
    rows = {r.event_id: r for r in result.collect()}
    assert set(rows) == {"e1", "e2"}
    # original e1 kept, not replaced by the redelivery
    assert utc_str(result.filter("event_id = 'e1'"), "delivered_at") == ["2026-12-03 10:01:00"]
    assert rows["e2"].payout_date == date(2026, 12, 3)  # late event lands on its own day


def test_silver_on_full_data_has_each_event_once(spark, data_dir):
    table = new_table_name()
    batch = silver(read_events(spark, str(data_dir / "events")))

    merge_into_silver(spark, batch, table)
    merge_into_silver(spark, batch, table)

    s = spark.table(table)
    assert s.count() == 3021
    assert s.select("event_id").distinct().count() == 3021
