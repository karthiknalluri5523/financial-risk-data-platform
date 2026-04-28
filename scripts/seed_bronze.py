"""Seed a small sample bronze Delta table so the local demo can run end-to-end."""
from __future__ import annotations

import shutil
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from pyspark.sql import Row

from src.utils.spark_session import get_spark

BRONZE_PATH = "data/sample/bronze/transactions"


def main() -> None:
    Path("data/sample/bronze").mkdir(parents=True, exist_ok=True)
    if Path(BRONZE_PATH).exists():
        shutil.rmtree(BRONZE_PATH)

    spark = get_spark("seed-bronze")
    base_ts = datetime(2026, 4, 26, 10, 0, 0)
    rows = []
    for i in range(20):
        rows.append(
            Row(
                transaction_id=f"T{i:05d}",
                account_id=f"ACC{i % 5:03d}",
                desk_id=f"DESK{i % 3}",
                amount=Decimal(str(round(100.0 + i * 37.5, 2))),
                currency="USD" if i % 2 == 0 else "EUR",
                transaction_ts=base_ts + timedelta(minutes=i),
                account_holder_name=f"Customer {i}",
                ssn=f"123-45-{6000 + i:04d}",
                email=f"cust{i}@example.com",
                risk_score=float(round((i * 0.07) % 1.0, 2)),
                _source_system="core-banking",
                _ingested_at=base_ts + timedelta(minutes=i),
            )
        )
    rows.append(
        Row(
            transaction_id="T00003",
            account_id="ACC003",
            desk_id="DESK0",
            amount=Decimal("999.99"),
            currency="USD",
            transaction_ts=base_ts + timedelta(minutes=3),
            account_holder_name="Customer 3 (corrected)",
            ssn="123-45-6003",
            email="cust3@example.com",
            risk_score=0.95,
            _source_system="core-banking",
            _ingested_at=base_ts + timedelta(hours=1),
        )
    )

    df = spark.createDataFrame(rows)
    df.write.format("delta").mode("overwrite").save(BRONZE_PATH)
    print(f"\n[OK] Seeded {df.count()} bronze rows to {BRONZE_PATH}\n")
    df.orderBy("transaction_id", "_ingested_at").show(5, truncate=False)


if __name__ == "__main__":
    main()
