from src.validations.data_quality import DataQualityRunner, Rule


def test_not_null_passes(spark):
    df = spark.createDataFrame([("a",), ("b",)], ["transaction_id"])
    report = DataQualityRunner([Rule.not_null("transaction_id")]).run(df)
    assert report.passed


def test_not_null_fails(spark):
    df = spark.createDataFrame([("a",), (None,)], ["transaction_id"])
    report = DataQualityRunner([Rule.not_null("transaction_id")]).run(df)
    assert not report.passed
    assert report.results[0].failed_count == 1


def test_unique_detects_duplicates(spark):
    df = spark.createDataFrame([("a",), ("a",), ("b",)], ["transaction_id"])
    report = DataQualityRunner([Rule.unique("transaction_id")]).run(df)
    assert not report.passed


def test_range_passes(spark):
    df = spark.createDataFrame([(10.0,), (20.0,)], ["amount"])
    report = DataQualityRunner([Rule.range("amount", 0, 100)]).run(df)
    assert report.passed


def test_range_fails(spark):
    df = spark.createDataFrame([(10.0,), (200.0,)], ["amount"])
    report = DataQualityRunner([Rule.range("amount", 0, 100)]).run(df)
    assert not report.passed
    assert report.results[0].failed_count == 1


def test_in_set(spark):
    df = spark.createDataFrame([("USD",), ("EUR",), ("XYZ",)], ["currency"])
    report = DataQualityRunner([Rule.in_set("currency", ["USD", "EUR", "GBP"])]).run(df)
    assert not report.passed
    assert report.results[0].failed_count == 1


def test_summary_string(spark):
    df = spark.createDataFrame([("a",)], ["transaction_id"])
    report = DataQualityRunner([Rule.not_null("transaction_id")]).run(df)
    text = report.summary()
    assert "PASS" in text
    assert "not_null::transaction_id" in text
