"""
One behavioural suite that every IdempotentMergeSink must pass.

Each case builds a batch in the shape that sink receives in the pipeline.
The suite then checks the two properties exactly-once depends on: a batch
holding the same message twice merges without error, and replaying a batch
leaves the table unchanged. A new sink that is added to ``CASES`` and passes
can replace any other in a foreachBatch writer.
"""

import json
from datetime import datetime, timezone

import pytest

from src.producer.transaction_producer import generate_transaction
from src.streaming.cdc import AccountsSink, parse_debezium, to_account_changes
from src.streaming.dead_letter import DeltaDeadLetterSink, to_dead_letters
from src.streaming.merge import IdempotentMergeSink
from src.streaming.sinks import FraudAlertSink, SilverTransactionsSink
from src.streaming.transforms import parse_transactions, to_silver
from tests.conftest import kafka_rows, table

pytestmark = pytest.mark.spark

T0 = datetime(2026, 6, 1, 8, 0, tzinfo=timezone.utc)


def _events(spark):
    fraud = generate_transaction(event_time=T0, force_fraud=True)
    fraud.update(merchant_category="Gambling", currency="USD", amount=9000.0)
    txns = [generate_transaction(event_time=T0), fraud]
    return to_silver(parse_transactions(kafka_rows(spark, txns + txns)))


def _dead_letters(spark):
    return to_dead_letters(parse_transactions(kafka_rows(spark, [("A", "{bad"), ("B", "[]"), ("C", "null")])))


def _account_changes(spark):
    after = {"account_id": "A1", "customer_name": "Sipho", "province": "Limpopo", "risk_tier": "LOW",
             "credit_limit_zar": 1000.0, "status": "ACTIVE", "updated_at": "2026-02-01T08:00:00Z"}
    env = {"before": None, "after": after, "op": "c", "ts_ms": 1, "source": {"lsn": 10, "ts_ms": 1}}
    msg = ("A1", json.dumps(env))
    return to_account_changes(parse_debezium(kafka_rows(spark, [msg, msg])))


CASES = {
    "silver_transactions": (SilverTransactionsSink, "silver_transactions", _events, ["transaction_id"]),
    "fraud_alerts": (FraudAlertSink, "fraud_alerts", _events, ["transaction_id"]),
    "dead_letter": (DeltaDeadLetterSink, "dead_letter", _dead_letters, ["source_offset"]),
    "accounts": (AccountsSink, "accounts", _account_changes, ["account_id"]),
}


@pytest.fixture(params=list(CASES))
def case(request, spark, lake):
    sink_cls, table_attr, batch, order = CASES[request.param]
    sink = sink_cls(getattr(lake, table_attr))
    return sink, batch(spark), order


def test_is_an_idempotent_merge_sink(case):
    sink, _, _ = case
    assert isinstance(sink, IdempotentMergeSink)
    assert sink.key_columns


def test_batch_with_repeated_messages_merges(spark, case):
    sink, batch, order = case
    sink.write(batch, 0)
    rows = table(spark, sink.path, order)
    keys = [tuple(r[k] for k in sink.key_columns) for r in rows]
    assert rows and len(keys) == len(set(keys))


def test_replaying_a_batch_leaves_the_table_unchanged(spark, case):
    sink, batch, order = case
    sink.write(batch, 0)
    before = table(spark, sink.path, order)
    sink.write(batch, 0)
    assert table(spark, sink.path, order) == before
