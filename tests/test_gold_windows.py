"""
Gold windowed aggregation, run as a real streaming query.

The original notebook used countDistinct here, which Structured Streaming
rejects when the query starts. These tests start the query for real.
"""

import json
from datetime import datetime, timedelta, timezone

import pytest

from src.producer.transaction_producer import generate_transaction, status_update, write_kafka_shaped_files
from src.streaming.job import AVAILABLE_NOW, start_transaction_queries
from src.streaming.sources import LandingFileSource
from pyspark.sql import functions as F

from tests.conftest import table

pytestmark = pytest.mark.spark

T0 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)


def _txn(minute, second, account="ACC100001", **kw):
    t = generate_transaction(account_id=account, event_time=T0 + timedelta(minutes=minute, seconds=second))
    t.update(merchant_category="Groceries", province="Gauteng", currency="ZAR", amount=100.0, **kw)
    return t


def _run(spark, landing, lake):
    for q in start_transaction_queries(LandingFileSource(str(landing)).read(spark), lake, trigger=AVAILABLE_NOW):
        q.awaitTermination()
        assert q.exception() is None


def _write(path, events, prefix, first_offset=0):
    write_kafka_shaped_files(
        [(e["account_id"], json.dumps(e)) if isinstance(e, dict) else e for e in events],
        str(path), partitions=1, file_prefix=prefix, start_offsets={0: first_offset},
    )


def test_windows_are_final_counts_after_watermark(spark, lake, tmp_path):
    landing = tmp_path / "landing"
    a, b, c = _txn(0, 5, "ACC1"), _txn(0, 40, "ACC2"), _txn(0, 50, "ACC1")
    d = _txn(1, 10, "ACC3")
    _write(landing, [a, b, c, d,
                     a,                                                  # redelivery: not double counted
                     status_update(b, "SETTLED", T0 + timedelta(seconds=55)),  # lifecycle step: not a new purchase
                     ("ACC9", "{broken")], "b0")
    # A later event moves the watermark (max event time - 2 min) past both windows.
    _write(landing, [_txn(6, 0, "ACC4")], "b1", 100)
    _write(landing, [_txn(6, 1, "ACC4")], "b2", 200)
    _run(spark, landing, lake)

    gold = spark.read.format("delta").load(lake.gold_summary)
    rows = {r["w"]: r.asDict() for r in gold.withColumn("w", F.date_format("window_start", "HH:mm")).collect()}
    assert set(rows) == {"10:00", "10:01"}, "10:06 is still open (inside the watermark)"
    w0 = rows["10:00"]
    assert w0["transaction_count"] == 3
    assert w0["total_amount"] == 300.0
    assert w0["approx_unique_accounts"] == 2
    assert w0["window_end"] - w0["window_start"] == timedelta(minutes=1)
    assert rows["10:01"]["transaction_count"] == 1


def test_open_window_is_not_emitted_early(spark, lake, tmp_path):
    landing = tmp_path / "landing"
    _write(landing, [_txn(0, 1), _txn(0, 30)], "only")
    _run(spark, landing, lake)
    assert table(spark, lake.gold_summary, ["window_start"]) == []
