"""Step 4 tests: reconciliation rules, then the whole pipeline scored against the answer key."""
import json
import uuid
from datetime import date

from pipeline import (
    add_payout_date,
    dedup_events,
    expected_payouts,
    merge_into_silver,
    read_events,
    read_merchants,
    read_settlement_reports,
    reconcile,
    validate_events,
)

PAYOUT_COLS = "payout_date DATE, merchant_id STRING, gross BIGINT, refunds BIGINT, fees BIGINT, net_payout BIGINT"
DEC3 = date(2026, 12, 3)


def recon(spark, expected_rows, reported_rows):
    expected = spark.createDataFrame(expected_rows, PAYOUT_COLS)
    reported = spark.createDataFrame(reported_rows, PAYOUT_COLS)
    return {r.merchant_id: r for r in reconcile(spark, expected, reported).collect()}


# ---------- rules ----------

def test_identical_rows_are_matched(spark):
    row = (DEC3, "M001", 10000, 0, 320, 9680)
    [r] = recon(spark, [row], [row]).values()
    assert (r.variance_reason, r.variance, r.mismatched_fields) == ("matched", 0, "")


def test_missed_refund_is_amount_mismatch_with_positive_variance(spark):
    result = recon(
        spark,
        [(DEC3, "M001", 10000, 2000, 320, 7680)],
        [(DEC3, "M001", 10000, 0, 320, 9680)],  # report forgot the refund
    )
    r = result["M001"]
    assert r.variance_reason == "amount_mismatch"
    assert r.variance == 2000  # reported - expected: the merchant was overpaid
    assert r.mismatched_fields == "refunds, net_payout"


def test_row_missing_from_report(spark):
    result = recon(spark, [(DEC3, "M001", 10000, 0, 320, 9680)], [])
    r = result["M001"]
    assert r.variance_reason == "missing_in_report"
    assert r.reported_net is None
    assert r.variance == -9680


def test_row_only_in_report(spark):
    result = recon(spark, [], [(DEC3, "M002", 5000, 0, 175, 4825)])
    r = result["M002"]
    assert r.variance_reason == "unexpected_in_report"
    assert r.payout_date == DEC3  # key columns filled from the report side
    assert r.variance == 4825


def test_same_merchant_different_day_is_not_a_match(spark):
    result = reconcile(
        spark,
        spark.createDataFrame([(DEC3, "M001", 100, 0, 33, 67)], PAYOUT_COLS),
        spark.createDataFrame([(date(2026, 12, 4), "M001", 100, 0, 33, 67)], PAYOUT_COLS),
    ).collect()
    assert sorted(r.variance_reason for r in result) == ["missing_in_report", "unexpected_in_report"]


# ---------- end to end ----------

def test_pipeline_finds_exactly_the_planted_discrepancies(spark, data_dir):
    """Raw files -> validate -> dedup -> MERGE into silver -> gold -> reconcile, scored against the key."""
    merchants = read_merchants(spark, str(data_dir / "merchants.csv"))
    valid, _ = validate_events(read_events(spark, str(data_dir / "events")), merchants)

    silver_table = "silver_" + uuid.uuid4().hex[:8]
    merge_into_silver(spark, add_payout_date(dedup_events(valid)), silver_table)

    gold = expected_payouts(spark.table(silver_table), merchants)
    result = reconcile(spark, gold, read_settlement_reports(spark, str(data_dir / "settlement_reports")))

    flagged = {
        (r.payout_date.isoformat(), r.merchant_id): r
        for r in result.filter("variance_reason <> 'matched'").collect()
    }
    key = {(k["payout_date"], k["merchant_id"]): k for k in json.loads((data_dir / "answer_key.json").read_text())}

    assert set(flagged) == set(key)  # every planted error found, no false alarms
    for k, planted in key.items():
        assert flagged[k].variance_reason == planted["expected_variance_reason"], planted["planted"]
        if planted["variance"] is not None:
            assert flagged[k].variance == planted["variance"], planted["planted"]

    assert result.filter("variance_reason = 'matched'").count() == 347
