"""
Real broker, end to end: producer -> Kafka -> Spark -> Delta + dead-letter topic.

Needs the compose stack:  docker compose -f docker/docker-compose.yml up -d --wait
"""

import json
import shutil
import time
import uuid

import pytest

from src.producer.transaction_producer import ChaosConfig, EventGenerator, send_to_kafka
from src.streaming.config import KafkaSettings
from src.streaming.job import AVAILABLE_NOW, start_transaction_queries
from src.streaming.dead_letter import DeltaDeadLetterSink, FanOutDeadLetterSink, KafkaDeadLetterSink
from src.streaming.sources import KafkaSource
from tests.conftest import KAFKA_BOOTSTRAP, REQUIRE_INTEGRATION, broker_reachable, table
from tests.test_exactly_once_streaming import expected_state, snapshot

pytestmark = [
    pytest.mark.integration,
    pytest.mark.spark,
    pytest.mark.skipif(not REQUIRE_INTEGRATION and not broker_reachable(KAFKA_BOOTSTRAP), reason=f"no Kafka at {KAFKA_BOOTSTRAP}"),
]


@pytest.fixture
def topics():
    from kafka.admin import KafkaAdminClient, NewTopic

    suffix = uuid.uuid4().hex[:8]
    names = {"raw": f"it.transactions.{suffix}", "dlq": f"it.dlq.{suffix}"}
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    admin.create_topics([NewTopic(names["raw"], 3, 1), NewTopic(names["dlq"], 1, 1)])
    yield names
    try:
        admin.delete_topics(list(names.values()))
    finally:
        admin.close()


def consume_all(topic, expected, timeout=30):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA_BOOTSTRAP, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=2000)
    out, deadline = [], time.time() + timeout
    try:
        while len(out) < expected and time.time() < deadline:
            out.extend(consumer)
    finally:
        consumer.close()
    return out


def run(spark, lake, settings, topics):
    dlq = FanOutDeadLetterSink(DeltaDeadLetterSink(lake.dead_letter),
                               KafkaDeadLetterSink(KAFKA_BOOTSTRAP, topics["dlq"]))
    raw = KafkaSource.from_settings(settings, topics["raw"]).read(spark)
    queries = start_transaction_queries(raw, lake, dlq, trigger=AVAILABLE_NOW, gold=False)
    for q in queries:
        q.awaitTermination()
        assert q.exception() is None
    return queries[0]


def test_kafka_to_delta_exactly_once_with_dead_letter_topic(spark, lake, topics):
    gen = EventGenerator(chaos=ChaosConfig.chaotic(), seed=42)
    messages = list(gen.messages(800))
    send_to_kafka(messages, KAFKA_BOOTSTRAP, topics["raw"])
    settings = KafkaSettings(bootstrap_servers=KAFKA_BOOTSTRAP, max_offsets_per_trigger=300,
                             starting_offsets="earliest")

    q = run(spark, lake, settings, topics)

    # Silver equals the ground truth, despite redeliveries and late events
    expected_status, n_bad = expected_state(messages)
    rows = table(spark, lake.silver_transactions, ["transaction_id"])
    assert {r["transaction_id"]: r["status"] for r in rows} == expected_status
    assert {r["kafka_topic"] for r in rows} == {topics["raw"]}

    # Poison messages: in the Delta quarantine table and on the DLQ topic
    assert len(table(spark, lake.dead_letter, ["source_offset"])) == n_bad
    dlq = consume_all(topics["dlq"], n_bad)
    assert len(dlq) == n_bad
    payload = json.loads(dlq[0].value)
    assert payload["source_topic"] == topics["raw"] and payload["error_reason"]
    assert dict(dlq[0].headers)["error_reason"].decode() == payload["error_reason"]

    # Kafka source reports consumer lag to the monitoring listener
    assert "maxOffsetsBehindLatest" in q.lastProgress["sources"][0]["metrics"]

    # Replay every offset with a fresh checkpoint: the tables do not change
    before = snapshot(spark, lake)
    shutil.rmtree(lake.checkpoint("silver_transactions"))
    run(spark, lake, settings, topics)
    assert snapshot(spark, lake) == before
