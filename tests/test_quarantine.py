"""Quarantine and continue: bad records are set aside with a reason; everything else flows on."""
import json

from pipeline import read_events, read_merchants, validate_events

MERCHANTS = [("M001", "Merchant 001", 290, 30)]


def good(event_id, merchant_id="M001", **overrides):
    rec = {
        "event_id": event_id, "event_type": "charge.succeeded", "charge_id": "ch_" + event_id,
        "merchant_id": merchant_id, "amount": 1000, "currency": "USD",
        "event_ts": "2026-12-03T10:00:00Z", "delivered_at": "2026-12-03T10:01:00Z",
    }
    rec.update(overrides)
    return json.dumps(rec)


def validate_lines(spark, tmp_path, lines):
    """Write raw JSON lines to a file and run them through the real bronze reader + validation."""
    (tmp_path / "events").mkdir()
    (tmp_path / "events" / "batch.jsonl").write_text("\n".join(lines) + "\n")
    events = read_events(spark, str(tmp_path / "events"))
    merchants = spark.createDataFrame(MERCHANTS, "merchant_id STRING, name STRING, fee_bps BIGINT, fixed_fee BIGINT")
    valid, quarantined = validate_events(events, merchants)
    reasons = {r.event_id: r.quarantine_reason for r in quarantined.collect()}
    return [r.event_id for r in valid.collect()], reasons


def test_unknown_merchant_is_quarantined_and_others_continue(spark, tmp_path):
    valid, reasons = validate_lines(spark, tmp_path, [good("e1"), good("e2", merchant_id="M999")])
    assert valid == ["e1"]
    assert reasons == {"e2": "unknown_merchant"}


def test_unparseable_timestamp_is_quarantined(spark, tmp_path):
    valid, reasons = validate_lines(spark, tmp_path, [good("e1"), good("e2", event_ts="not-a-date")])
    assert valid == ["e1"]
    assert reasons == {"e2": "missing_required_field"}


def test_non_numeric_amount_is_quarantined(spark, tmp_path):
    valid, reasons = validate_lines(spark, tmp_path, [good("e1"), good("e2", amount="abc")])
    assert valid == ["e1"]
    assert reasons == {"e2": "missing_required_field"}


def test_missing_field_is_quarantined(spark, tmp_path):
    rec = json.loads(good("e2"))
    del rec["charge_id"]
    valid, reasons = validate_lines(spark, tmp_path, [good("e1"), json.dumps(rec)])
    assert valid == ["e1"]
    assert reasons == {"e2": "missing_required_field"}


def test_broken_json_line_is_quarantined(spark, tmp_path):
    valid, reasons = validate_lines(spark, tmp_path, [good("e1"), '{"event_id": "e2", "amount": '])
    assert valid == ["e1"]
    assert list(reasons.values()) == ["missing_required_field"]


def test_committed_data_has_nothing_quarantined(spark, data_dir):
    events = read_events(spark, str(data_dir / "events"))
    valid, quarantined = validate_events(events, read_merchants(spark, str(data_dir / "merchants.csv")))
    assert quarantined.count() == 0
    assert valid.count() == 3154
