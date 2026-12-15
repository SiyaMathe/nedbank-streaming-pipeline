"""
MERGE semantics, one micro-batch at a time, calling the foreachBatch writer
directly. Each test is one failure mode a naive ``whenMatchedUpdateAll()``
gets wrong.
"""

import json
from datetime import datetime, timedelta, timezone

import pytest

from src.producer.transaction_producer import generate_transaction, status_update
from src.streaming.dead_letter import DeltaDeadLetterSink
from src.streaming.sinks import TransactionBatchWriter
from tests.conftest import kafka_rows, table

pytestmark = pytest.mark.spark

T0 = datetime(2026, 3, 2, 9, 0, tzinfo=timezone.utc)


@pytest.fixture
def write_batch(spark, lake):
    writer = TransactionBatchWriter(lake, DeltaDeadLetterSink(lake.dead_letter))
    state = {"batch": 0}

    def _write(messages, start_offset=0, partition=0):
        writer(kafka_rows(spark, messages, partition=partition, start_offset=start_offset), state["batch"])
        state["batch"] += 1

    return _write


def silver(spark, lake):
    return {r["transaction_id"]: r for r in table(spark, lake.silver_transactions, ["transaction_id"])}


def test_new_transactions_are_inserted(spark, lake, write_batch):
    txns = [generate_transaction(event_time=T0) for _ in range(5)]
    write_batch(txns)
    assert set(silver(spark, lake)) == {t["transaction_id"] for t in txns}


def test_duplicates_in_one_batch_collapse_to_one_row(spark, lake, write_batch):
    """Without the per-key dedupe Delta raises: multiple source rows matched one target row."""
    t = generate_transaction(event_time=T0)
    write_batch([t])  # target row exists, so the duplicates below all *match* it
    write_batch([t, t, t])
    rows = silver(spark, lake)
    assert len(rows) == 1


def test_duplicates_in_first_batch_insert_once(spark, lake, write_batch):
    t = generate_transaction(event_time=T0)
    write_batch([t, t])
    assert len(silver(spark, lake)) == 1


def test_newer_status_updates_row(spark, lake, write_batch):
    t = generate_transaction(event_time=T0)
    write_batch([t])
    write_batch([status_update(t, "SETTLED", T0 + timedelta(seconds=30))], start_offset=1)
    assert silver(spark, lake)[t["transaction_id"]]["status"] == "SETTLED"


def test_latest_event_wins_within_a_batch(spark, lake, write_batch):
    t = generate_transaction(event_time=T0)
    settled = status_update(t, "SETTLED", T0 + timedelta(seconds=30))
    write_batch([settled, t])  # older AUTHORISED arrives last (higher offset)
    assert silver(spark, lake)[t["transaction_id"]]["status"] == "SETTLED"


def test_older_event_cannot_overwrite_newer(spark, lake, write_batch):
    """The bug in an unconditional whenMatchedUpdateAll(): a late event regresses state."""
    t = generate_transaction(event_time=T0)
    reversed_ = status_update(t, "REVERSED", T0 + timedelta(minutes=5))
    write_batch([reversed_])
    write_batch([t], start_offset=1)  # late AUTHORISED in a later batch
    row = silver(spark, lake)[t["transaction_id"]]
    assert row["status"] == "REVERSED"
    assert row["event_id"] == reversed_["event_id"]


def test_redelivery_of_applied_event_is_a_noop(spark, lake, write_batch):
    t = generate_transaction(event_time=T0)
    write_batch([t])
    before = table(spark, lake.silver_transactions, ["transaction_id"])
    write_batch([t], start_offset=7)  # same message redelivered at a later offset
    assert table(spark, lake.silver_transactions, ["transaction_id"]) == before


def test_replaying_a_batch_changes_nothing(spark, lake, write_batch):
    """Spark re-runs the last batch after a crash between MERGE and checkpoint commit."""
    t = generate_transaction(event_time=T0, force_fraud=True)
    batch = [t, status_update(t, "SETTLED", T0 + timedelta(seconds=5)), ("ACC1", "not json")]
    write_batch(batch)
    snapshot = {p: table(spark, getattr(lake, p), [c]) for p, c in [
        ("silver_transactions", "transaction_id"), ("fraud_alerts", "transaction_id"),
        ("dead_letter", "source_offset"),
    ]}
    write_batch(batch)  # identical offsets, as on a replay
    for p, c in [("silver_transactions", "transaction_id"), ("fraud_alerts", "transaction_id"),
                 ("dead_letter", "source_offset")]:
        assert table(spark, getattr(lake, p), [c]) == snapshot[p], p


def test_fraud_alert_raised_once_per_transaction(spark, lake, write_batch):
    t = generate_transaction(event_time=T0)
    t.update(merchant_category="Gambling", currency="USD", amount=9000.0)
    write_batch([t])
    write_batch([status_update(t, "SETTLED", T0 + timedelta(seconds=10))], start_offset=1)
    alerts = table(spark, lake.fraud_alerts, ["transaction_id"])
    assert [a["transaction_id"] for a in alerts] == [t["transaction_id"]]


def test_invalid_messages_go_to_dead_letter_not_silver(spark, lake, write_batch):
    good = generate_transaction(event_time=T0)
    bad = generate_transaction(event_time=T0)
    bad["amount"] = -5
    write_batch([good, ("ACC1", json.dumps(bad)), ("ACC2", "{oops")])
    assert set(silver(spark, lake)) == {good["transaction_id"]}
    reasons = sorted(r["error_reason"] for r in table(spark, lake.dead_letter, ["source_offset"]))
    assert reasons == ["invalid_amount:non_positive", "malformed_json"]
