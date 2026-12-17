"""Step 3 tests: fees, rounding and daily expected payouts."""
import json

import pytest
from pyspark.sql import functions as F

from pipeline import (
    add_payout_date,
    dedup_events,
    expected_payouts,
    read_events,
    read_merchants,
    validate_events,
)

MERCHANTS = [
    ("M001", "Merchant 001", 290, 30),  # 2.9% + 30c
    ("M002", "Merchant 002", 300, 0),   # 3.0%, no fixed fee
]


def merchants_df(spark):
    return spark.createDataFrame(MERCHANTS, "merchant_id STRING, name STRING, fee_bps BIGINT, fixed_fee BIGINT")


def silver_df(spark, rows):
    """Silver-shaped events from (event_type, merchant_id, amount, event_ts) tuples."""
    full = [
        (f"e{i}", etype, f"ch{i}", mid, amount, "USD", ts, ts)
        for i, (etype, mid, amount, ts) in enumerate(rows)
    ]
    df = spark.createDataFrame(
        full,
        "event_id STRING, event_type STRING, charge_id STRING, merchant_id STRING, amount BIGINT, "
        "currency STRING, event_ts STRING, delivered_at STRING",
    )
    df = df.withColumn("event_ts", F.to_timestamp("event_ts")).withColumn("delivered_at", F.to_timestamp("delivered_at"))
    return add_payout_date(df)


def payouts(spark, rows):
    out = expected_payouts(silver_df(spark, rows), merchants_df(spark))
    return {(r.payout_date.isoformat(), r.merchant_id): r for r in out.collect()}


def fee_for(spark, amount, merchant="M001"):
    [row] = payouts(spark, [("charge.succeeded", merchant, amount, "2026-12-03 10:00:00")]).values()
    return row.fees


# ---------- fees and rounding ----------

@pytest.mark.parametrize(
    "amount, expected_fee",
    [
        (2500, 73 + 30),  # 72.5 -> 73: exactly half rounds UP
        (1500, 44 + 30),  # 43.5 -> 44
        (1499, 43 + 30),  # 43.471 -> 43
        (1517, 44 + 30),  # 43.993 -> 44
        (100, 3 + 30),    # 2.9 -> 3
    ],
)
def test_fee_rounds_half_up(spark, amount, expected_fee):
    assert fee_for(spark, amount) == expected_fee


def test_fee_is_half_up_not_bankers_rounding(spark):
    # 72.5: half up gives 73; banker's rounding (half to even, Spark's bround, Python's round,
    # C#'s default Math.Round) would give 72. A 1-cent difference per charge adds up.
    assert fee_for(spark, 2500) == 73 + 30
    assert round(72.5) == 72  # why the fee can't be calculated with Python's round()


def test_fee_uses_each_merchants_own_settings(spark):
    assert fee_for(spark, 10000, "M001") == 290 + 30
    assert fee_for(spark, 10000, "M002") == 300 + 0


# ---------- refunds ----------

def test_refund_does_not_return_fee(spark):
    result = payouts(spark, [
        ("charge.succeeded", "M001", 10000, "2026-12-03 10:00:00"),
        ("charge.refunded", "M001", 10000, "2026-12-03 15:00:00"),
    ])
    row = result[("2026-12-03", "M001")]
    assert (row.gross, row.refunds, row.fees) == (10000, 10000, 320)
    assert row.net_payout == -320  # full refund, merchant still pays the fee


def test_refund_counts_on_its_own_day_not_the_charge_day(spark):
    result = payouts(spark, [
        ("charge.succeeded", "M001", 10000, "2026-12-03 10:00:00"),
        ("charge.refunded", "M001", 4000, "2026-12-05 09:00:00"),
    ])
    assert result[("2026-12-03", "M001")].refunds == 0
    dec5 = result[("2026-12-05", "M001")]
    assert (dec5.gross, dec5.refunds, dec5.fees, dec5.net_payout) == (0, 4000, 0, -4000)


# ---------- aggregation ----------

def test_one_row_per_merchant_per_day(spark):
    result = payouts(spark, [
        ("charge.succeeded", "M001", 10000, "2026-12-03 10:00:00"),
        ("charge.succeeded", "M001", 5000, "2026-12-03 11:00:00"),
        ("charge.succeeded", "M002", 10000, "2026-12-03 12:00:00"),
        ("charge.succeeded", "M001", 2000, "2026-12-04 09:00:00"),
    ])
    assert set(result) == {("2026-12-03", "M001"), ("2026-12-03", "M002"), ("2026-12-04", "M001")}
    m1 = result[("2026-12-03", "M001")]
    assert (m1.gross, m1.fees) == (15000, (290 + 30) + (145 + 30))
    assert m1.net_payout == 15000 - 495


def test_money_columns_are_integers(spark):
    out = expected_payouts(
        silver_df(spark, [("charge.succeeded", "M001", 2500, "2026-12-03 10:00:00")]), merchants_df(spark)
    )
    types = dict(out.dtypes)
    assert all(types[c] == "bigint" for c in ["gross", "refunds", "fees", "net_payout"])


# ---------- full data ----------

def test_full_data_matches_answer_key_expected_values(spark, data_dir):
    merchants = read_merchants(spark, str(data_dir / "merchants.csv"))
    valid, _ = validate_events(read_events(spark, str(data_dir / "events")), merchants)
    gold = expected_payouts(add_payout_date(dedup_events(valid)), merchants)
    rows = {(r.payout_date.isoformat(), r.merchant_id): r for r in gold.collect()}

    assert len(rows) == 350  # 50 merchants x 7 days
    for planted in json.loads((data_dir / "answer_key.json").read_text()):
        key = (planted["payout_date"], planted["merchant_id"])
        assert rows[key].net_payout == planted["expected_net"], planted["planted"]
