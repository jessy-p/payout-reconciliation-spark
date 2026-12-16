"""Smoke tests: prove Spark, Delta and the input files work before any pipeline code exists."""


def test_delta_roundtrip(spark, tmp_path):
    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a"), (2, "b")], "id INT, v STRING").write.format("delta").save(path)
    assert spark.read.format("delta").load(path).count() == 2


def test_input_files_are_readable(spark, data_dir):
    events = spark.read.json(str(data_dir / "events"))
    merchants = spark.read.csv(str(data_dir / "merchants.csv"), header=True)
    reports = spark.read.csv(str(data_dir / "settlement_reports"), header=True)

    assert events.count() > 0
    assert merchants.count() == 50
    assert reports.count() > 0
    assert {"event_id", "event_ts", "delivered_at", "amount"} <= set(events.columns)
