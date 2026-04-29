from datetime import datetime
from decimal import Decimal

from src.transformations.bronze_to_silver import clean, mask_pii
from src.transformations.silver_to_gold import daily_summary, high_risk


def test_clean_drops_null_ids(spark):
    rows = [
        ("t1", "10.50", "usd", "2025-01-01 10:00:00"),
        (None, "5.00", "usd", "2025-01-01 10:01:00"),
    ]
    df = spark.createDataFrame(rows, ["transaction_id", "amount", "currency", "transaction_ts"])
    out = clean(df)
    assert out.count() == 1
    assert out.first()["currency"] == "USD"


def test_mask_pii_hashes_columns(spark):
    df = spark.createDataFrame(
        [("t1", "Karthik", "k@x.com")],
        ["transaction_id", "account_holder_name", "email"])
    out = mask_pii(df)
    row = out.first()
    assert row["account_holder_name"] != "Karthik"
    assert len(row["account_holder_name"]) == 64


def test_daily_summary_aggregates(spark):
    rows = [
        ("a1", Decimal("10.0"), datetime(2025, 1, 1, 10, 0)),
        ("a1", Decimal("20.0"), datetime(2025, 1, 1, 11, 0)),
        ("a2", Decimal("5.0"), datetime(2025, 1, 1, 12, 0)),
    ]
    df = spark.createDataFrame(rows, ["account_id", "amount", "transaction_ts"])
    summary = daily_summary(df).collect()
    by_account = {r["account_id"]: r for r in summary}
    assert by_account["a1"]["total_amount"] == Decimal("30.0")
    assert by_account["a1"]["txn_count"] == 2


def test_high_risk_filters(spark):
    rows = [
        ("t1", "a1", Decimal("10.0"), "USD", 0.9, datetime(2025, 1, 1)),
        ("t2", "a1", Decimal("10.0"), "USD", 0.5, datetime(2025, 1, 1)),
    ]
    df = spark.createDataFrame(
        rows,
        ["transaction_id", "account_id", "amount", "currency", "risk_score", "transaction_ts"])
    out = high_risk(df).collect()
    assert len(out) == 1
    assert out[0]["transaction_id"] == "t1"
