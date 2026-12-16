"""
Dead letters: messages that failed validation, never silently dropped.

Both streams (transactions and Debezium CDC) project their rejected rows into
one shape, ``DEAD_LETTER_SCHEMA``, keyed by source position. Where they go is
behind the ``DeadLetterSink`` protocol, so the batch writers do not know
whether a dead letter lands in Delta, on a Kafka topic, or both.
"""

from __future__ import annotations

from typing import Mapping, Optional, Protocol

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.streaming.merge import IdempotentMergeSink
from src.streaming.schemas import DEAD_LETTER_SCHEMA


def to_dead_letters(parsed: DataFrame) -> DataFrame:
    """
    Rows that failed validation (non-NULL ``error_reason``), in the dead-letter
    table's shape. Works for any parser that keeps the Kafka coordinates as
    ``kafka_topic``/``kafka_partition``/``kafka_offset``/``kafka_key``/``kafka_timestamp``
    and the payload as ``raw_value``.
    """
    return (
        parsed.filter(F.col("error_reason").isNotNull())
        .select(
            F.col("kafka_topic").alias("source_topic"),
            F.col("kafka_partition").alias("source_partition"),
            F.col("kafka_offset").alias("source_offset"),
            "kafka_key",
            "raw_value",
            "error_reason",
            "kafka_timestamp",
            F.current_timestamp().alias("dead_lettered_at"),
        )
        .select([f.name for f in DEAD_LETTER_SCHEMA])
    )


class DeadLetterSink(Protocol):
    def write(self, rows: DataFrame, batch_id: int) -> None: ...


class DeltaDeadLetterSink(IdempotentMergeSink):
    """
    Queryable quarantine table. Keyed by source position, so exactly-once.
    Insert-only and no dedupe: one position holds one message, and a replay
    finds it already quarantined.
    """

    key_columns = ("source_topic", "source_partition", "source_offset")
    target_schema = DEAD_LETTER_SCHEMA


class KafkaDeadLetterSink:
    """
    Dead-letter *topic* for downstream replay tooling. Kafka writes from Spark
    are at-least-once, so a replayed batch can repeat a DLQ message; consumers
    dedupe on (source_topic, source_partition, source_offset), which the
    payload carries. The Delta sink above is the exactly-once record.

    ``options`` carries producer auth, e.g. ``event_hubs_kafka_options(...)``
    to write the DLQ to an Event Hub.
    """

    def __init__(self, bootstrap_servers: str, topic: str, options: Optional[Mapping[str, str]] = None):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.options = dict(options or {})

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
            .options(**self.options)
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
