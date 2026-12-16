"""
Log-based CDC: Postgres ``public.accounts`` -> Debezium -> Kafka -> Delta.

Why log-based rather than an ``updated_at`` watermark query: a watermark
query only sees rows that still exist, so hard DELETEs are invisible to it.
Debezium reads the write-ahead log, so a delete arrives as an event (op = 'd').

Deletes are applied as *soft* deletes (``_is_deleted = true``) and the row
keeps its LSN. That tombstone row is what stops an older, replayed insert or
update from resurrecting a deleted account. Query ``active_accounts`` for the
current view.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.streaming.dead_letter import DeadLetterSink
from src.streaming.merge import IdempotentMergeSink
from src.streaming.schemas import DEBEZIUM_ENVELOPE_SCHEMA, SILVER_ACCOUNTS_SCHEMA
from src.streaming.transforms import JSON_OPTIONS
from src.streaming.validation import OneOf, RequiredField, ValidationChain, WellFormedJson
from src.streaming.writers import MicroBatchWriter

SUPPORTED_OPS = ("c", "u", "d", "r")  # create, update, delete, snapshot read


def debezium_rules() -> ValidationChain:
    """
    Dead-letter rules for a Debezium change event. ``row`` is the before-image
    for a delete and the after-image otherwise; a NULL row also fails the
    ``account_id`` check, because a field of a NULL struct is NULL.
    """
    return ValidationChain(
        WellFormedJson("e"),
        OneOf("e.op", SUPPORTED_OPS, reason="unsupported_op"),
        RequiredField("source.lsn"),
        RequiredField("account_id", column="row.account_id"),
    )


def parse_debezium(raw: DataFrame) -> DataFrame:
    """
    Kafka-shaped rows -> parsed envelope + ``error_reason``.

    Tombstones (NULL value, emitted after each delete for log compaction)
    carry no information the delete event didn't, so they are dropped here.
    """
    e = F.col("e")
    parsed = raw.filter(F.col("value").isNotNull()).select(
        F.col("key").alias("kafka_key"),
        F.col("value").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json("value", DEBEZIUM_ENVELOPE_SCHEMA, JSON_OPTIONS).alias("e"),
    )
    row = F.when(e["op"] == "d", e["before"]).otherwise(e["after"])
    return parsed.withColumn("row", row).withColumn("error_reason", debezium_rules().error_reason())


def to_account_changes(parsed: DataFrame) -> DataFrame:
    """Valid change events -> Silver accounts row shape (one row per change)."""
    return (
        parsed.filter(F.col("error_reason").isNull())
        .select(
            "row.account_id", "row.customer_name", "row.province", "row.risk_tier",
            "row.credit_limit_zar", "row.status",
            F.to_timestamp("row.updated_at").alias("updated_at"),
            (F.col("e.op") == "d").alias("_is_deleted"),
            F.col("e.op").alias("_cdc_op"),
            F.col("e.source.lsn").alias("_source_lsn"),
            F.timestamp_millis(F.col("e.source.ts_ms")).alias("_source_ts"),
            F.col("kafka_offset").alias("_kafka_offset"),
            F.current_timestamp().alias("_ingested_at"),
        )
        .select([f.name for f in SILVER_ACCOUNTS_SCHEMA])
    )


class AccountsSink(IdempotentMergeSink):
    """
    Apply the newest change per account. Postgres LSNs are monotonic, so
    ``s._source_lsn > t._source_lsn`` is a total order per row: replays and
    duplicates (equal LSN) are no-ops, stale events (lower LSN) are ignored.
    """

    key_columns = ("account_id",)
    order_columns = ("_source_lsn", "_kafka_offset")
    target_schema = SILVER_ACCOUNTS_SCHEMA

    def update_condition(self) -> str:
        return "s._source_lsn > t._source_lsn"


class AccountsCdcBatchWriter(MicroBatchWriter):
    """``foreachBatch`` callback for the Debezium topic: dead-letter, then MERGE accounts."""

    name = "accounts cdc"

    def __init__(self, accounts_path: str, dead_letter_sink: DeadLetterSink):
        self.accounts_path = accounts_path
        super().__init__(dead_letter_sink, sinks=[AccountsSink(accounts_path)])

    def parse(self, raw: DataFrame) -> DataFrame:
        return parse_debezium(raw)

    def valid_rows(self, parsed: DataFrame) -> DataFrame:
        return to_account_changes(parsed)


def active_accounts(spark: SparkSession, accounts_path: str) -> DataFrame:
    """Current accounts, with soft-deleted rows filtered out."""
    return spark.read.format("delta").load(accounts_path).filter(~F.col("_is_deleted"))
