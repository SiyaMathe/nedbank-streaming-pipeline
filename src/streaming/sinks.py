"""
foreachBatch writers. Each one is idempotent, which is what turns Spark's
at-least-once micro-batch replay into exactly-once table state.

The Delta tables are written by ``IdempotentMergeSink`` subclasses (see
``src.streaming.merge`` for why idempotency is needed and how the template works).
"""

from __future__ import annotations

import logging
from typing import Protocol

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.streaming.config import LakePaths
from src.streaming.merge import IdempotentMergeSink
from src.streaming.schemas import FRAUD_ALERTS_SCHEMA
from src.streaming.transforms import dead_letters, latest_per_key, parse_transactions, to_silver

logger = logging.getLogger(__name__)

# A source row replaces the target row only if it is a strictly newer event.
# Ties on event time fall back to Kafka offset; messages are keyed by account,
# so all events for one transaction share a partition and offsets are ordered.
# A redelivery of the event already applied (same event_id) is a no-op.
SILVER_NEWER_THAN_TARGET = (
    "s.event_ts > t.event_ts OR "
    "(s.event_ts = t.event_ts AND s.event_id <> t.event_id AND s.kafka_offset > t.kafka_offset)"
)


class SilverTransactionsSink(IdempotentMergeSink):
    """Latest state per transaction: the newest event per ``transaction_id`` wins."""

    key_columns = ("transaction_id",)
    order_columns = ("event_ts", "kafka_offset")

    def update_condition(self) -> str:
        return SILVER_NEWER_THAN_TARGET


def insert_fraud_alerts(alerts_path: str, events: DataFrame) -> None:
    """
    One alert per high-risk transaction. Insert-only MERGE rather than append:
    a replayed batch finds the alert already there and inserts nothing.
    """
    high_risk = latest_per_key(events.filter("is_high_risk"), "transaction_id", ["event_ts", "kafka_offset"])
    alerts = high_risk.withColumn("alert_generated_at", F.current_timestamp()).select(
        [f.name for f in FRAUD_ALERTS_SCHEMA]
    )
    (
        DeltaTable.forPath(events.sparkSession, alerts_path).alias("t")
        .merge(alerts.alias("s"), "t.transaction_id = s.transaction_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


# ---------------------------------------------------------------------------
# Dead-letter sinks
# ---------------------------------------------------------------------------
class DeadLetterSink(Protocol):
    def write(self, rows: DataFrame, batch_id: int) -> None: ...


class DeltaDeadLetterSink:
    """Queryable quarantine table. Keyed by source position, so exactly-once."""

    def __init__(self, path: str):
        self.path = path

    def write(self, rows: DataFrame, batch_id: int) -> None:
        (
            DeltaTable.forPath(rows.sparkSession, self.path).alias("t")
            .merge(
                rows.alias("s"),
                "t.source_topic = s.source_topic AND t.source_partition = s.source_partition "
                "AND t.source_offset = s.source_offset",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )


class KafkaDeadLetterSink:
    """
    Dead-letter *topic* for downstream replay tooling. Kafka writes from Spark
    are at-least-once, so a replayed batch can repeat a DLQ message; consumers
    dedupe on (source_topic, source_partition, source_offset), which the
    payload carries. The Delta sink above is the exactly-once record.
    """

    def __init__(self, bootstrap_servers: str, topic: str):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic

    def write(self, rows: DataFrame, batch_id: int) -> None:
        payload = F.to_json(F.struct(
            "error_reason", "source_topic", "source_partition", "source_offset",
            "raw_value", F.date_format("kafka_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("kafka_timestamp"),
        ))
        (
            rows.select(
                F.col("kafka_key").alias("key"),
                payload.alias("value"),
                F.array(
                    F.struct(F.lit("error_reason").alias("key"), F.encode("error_reason", "UTF-8").alias("value"))
                ).alias("headers"),
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option("topic", self.topic)
            .option("includeHeaders", "true")
            .save()
        )


class FanOutDeadLetterSink:
    def __init__(self, *sinks: DeadLetterSink):
        self.sinks = sinks

    def write(self, rows: DataFrame, batch_id: int) -> None:
        for sink in self.sinks:
            sink.write(rows, batch_id)


# ---------------------------------------------------------------------------
# The micro-batch writer for the transactions stream
# ---------------------------------------------------------------------------
class TransactionBatchWriter:
    """``foreachBatch`` callback: dead-letter, upsert Silver, raise alerts."""

    def __init__(self, paths: LakePaths, dead_letter_sink: DeadLetterSink):
        self.paths = paths
        self.dead_letter_sink = dead_letter_sink
        self.silver = SilverTransactionsSink(paths.silver_transactions)

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        # No batch_df.isEmpty() here: that extra scan is counted in the query's
        # numInputRows and would overstate throughput in the monitoring.
        parsed = parse_transactions(batch_df).persist()
        try:
            bad = dead_letters(parsed).persist()
            n_bad = bad.count()
            if n_bad:
                self.dead_letter_sink.write(bad, batch_id)
            bad.unpersist()

            events = to_silver(parsed).persist()
            n_events = events.count()
            if n_events:
                self.silver.write(events, batch_id)
                insert_fraud_alerts(self.paths.fraud_alerts, events)
            events.unpersist()
            logger.info("[silver batch %s] events=%s dead_lettered=%s", batch_id, n_events, n_bad)
        finally:
            parsed.unpersist()
