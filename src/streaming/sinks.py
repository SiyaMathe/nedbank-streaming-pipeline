"""
foreachBatch writers. Each one is idempotent, which is what turns Spark's
at-least-once micro-batch replay into exactly-once table state.

The Delta tables are written by ``IdempotentMergeSink`` subclasses (see
``src.streaming.merge`` for why idempotency is needed and how the template works).
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.streaming.config import LakePaths
from src.streaming.dead_letter import DeadLetterSink, to_dead_letters
from src.streaming.merge import IdempotentMergeSink
from src.streaming.schemas import FRAUD_ALERTS_SCHEMA
from src.streaming.transforms import parse_transactions, to_silver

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


class FraudAlertSink(IdempotentMergeSink):
    """
    One alert per high-risk transaction. Insert-only MERGE rather than append:
    a replayed batch finds the alert already there and inserts nothing.
    """

    key_columns = ("transaction_id",)
    order_columns = ("event_ts", "kafka_offset")
    target_schema = FRAUD_ALERTS_SCHEMA

    def prepare(self, rows: DataFrame) -> DataFrame:
        return rows.filter("is_high_risk").withColumn("alert_generated_at", F.current_timestamp())


# ---------------------------------------------------------------------------
# The micro-batch writer for the transactions stream
# ---------------------------------------------------------------------------
class TransactionBatchWriter:
    """``foreachBatch`` callback: dead-letter, upsert Silver, raise alerts."""

    def __init__(self, paths: LakePaths, dead_letter_sink: DeadLetterSink):
        self.paths = paths
        self.dead_letter_sink = dead_letter_sink
        self.silver = SilverTransactionsSink(paths.silver_transactions)
        self.fraud_alerts = FraudAlertSink(paths.fraud_alerts)

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        # No batch_df.isEmpty() here: that extra scan is counted in the query's
        # numInputRows and would overstate throughput in the monitoring.
        parsed = parse_transactions(batch_df).persist()
        try:
            bad = to_dead_letters(parsed).persist()
            n_bad = bad.count()
            if n_bad:
                self.dead_letter_sink.write(bad, batch_id)
            bad.unpersist()

            events = to_silver(parsed).persist()
            n_events = events.count()
            if n_events:
                self.silver.write(events, batch_id)
                self.fraud_alerts.write(events, batch_id)
            events.unpersist()
            logger.info("[silver batch %s] events=%s dead_lettered=%s", batch_id, n_events, n_bad)
        finally:
            parsed.unpersist()
