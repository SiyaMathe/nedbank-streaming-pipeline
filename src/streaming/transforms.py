"""
Pure DataFrame transformations: parse -> validate -> enrich -> dedupe.

Nothing here writes anywhere, so every function is unit-testable on a static
DataFrame and is reused unchanged by the streaming queries.
"""

from __future__ import annotations

from functools import reduce
from typing import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.fraud_rules import (
    FRAUD_SCORE_WEIGHTS,
    HIGH_AMOUNT_ZAR_THRESHOLD,
    HIGH_RISK_CATEGORIES,
    HIGH_RISK_THRESHOLD,
    LARGE_ATM_THRESHOLD,
    REVIEW_THRESHOLD,
)
from src.streaming.schemas import (
    CORRUPT_COL,
    DEAD_LETTER_SCHEMA,
    SILVER_TRANSACTIONS_SCHEMA,
    TRANSACTION_EVENT_SCHEMA,
)
from src.streaming.validation import NotNull, OneOf, Positive, RequiredField, ValidationChain, WellFormedJson

JSON_OPTIONS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_COL}
SUPPORTED_STATUSES = ("AUTHORISED", "SETTLED", "REVERSED")


def _first_error(checks: Sequence[tuple[Column, str]]) -> Column:
    """Reason for the first failing check, or NULL when the row is valid."""
    expr = F.lit(None).cast("string")
    for failed, reason in reversed(checks):
        expr = F.when(failed, F.lit(reason)).otherwise(expr)
    return expr


# ---------------------------------------------------------------------------
# Parse + validate
# ---------------------------------------------------------------------------
def transaction_rules() -> ValidationChain:
    """Dead-letter rules for a transaction event, in priority order."""
    return ValidationChain(
        NotNull("raw_value", reason="empty_payload"),
        WellFormedJson("e"),
        RequiredField("event_id"),
        RequiredField("transaction_id"),
        RequiredField("account_id"),
        NotNull("e.amount", reason="invalid_amount:missing"),
        Positive("e.amount", reason="invalid_amount:non_positive"),
        NotNull("event_ts", reason="invalid_event_time"),
        OneOf("e.status", SUPPORTED_STATUSES, reason="unsupported_status"),
    )


def parse_transactions(raw: DataFrame) -> DataFrame:
    """
    Kafka-shaped rows (key, value, topic, partition, offset, timestamp) ->
    one row per message with the parsed payload under ``e`` and an
    ``error_reason`` that is NULL for valid events.
    """
    e = F.col("e")
    parsed = (
        raw.select(
            F.col("key").alias("kafka_key"),
            F.col("value").alias("raw_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json("value", TRANSACTION_EVENT_SCHEMA, JSON_OPTIONS).alias("e"),
        )
        .withColumn("event_ts", F.to_timestamp(e["event_time"]))
    )
    return parsed.withColumn("error_reason", transaction_rules().error_reason())


def dead_letters(parsed: DataFrame) -> DataFrame:
    """Rows that failed validation, in the dead-letter table's shape."""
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


# ---------------------------------------------------------------------------
# Enrich
# ---------------------------------------------------------------------------
def fraud_flag_columns() -> dict[str, Column]:
    """Same rules as ``src.reference.pandas_reference.FRAUD_RULES``, as Spark columns."""
    amount, currency = F.col("amount"), F.col("currency")
    category, device, channel = F.col("merchant_category"), F.col("device_id"), F.col("channel")
    flags = {
        "high_amount_zar": (currency == "ZAR") & (amount > HIGH_AMOUNT_ZAR_THRESHOLD),
        "high_risk_category": category.isin(*HIGH_RISK_CATEGORIES),
        "foreign_currency": currency.isNotNull() & (currency != "ZAR"),
        "large_atm_withdrawal": (category == "ATM Withdrawal") & (amount > LARGE_ATM_THRESHOLD),
        "no_device_id": device.isNull() & (channel == "Online"),
    }
    return {name: F.coalesce(expr, F.lit(False)) for name, expr in flags.items()}


def with_fraud_features(df: DataFrame) -> DataFrame:
    flags = fraud_flag_columns()
    for name, expr in flags.items():
        df = df.withColumn(f"flag_{name}", expr)
    score = reduce(
        lambda acc, name: acc + F.col(f"flag_{name}").cast("double") * F.lit(FRAUD_SCORE_WEIGHTS[name]),
        flags,
        F.lit(0.0),
    )
    return (
        df.withColumn("fraud_score", F.round(score, 4))
        .withColumn("is_high_risk", F.col("fraud_score") >= HIGH_RISK_THRESHOLD)
        .withColumn(
            "requires_review",
            (F.col("fraud_score") >= REVIEW_THRESHOLD) & (F.col("fraud_score") < HIGH_RISK_THRESHOLD),
        )
    )


def to_silver(parsed: DataFrame) -> DataFrame:
    """Valid events -> Silver row shape (one row per *event*, not yet deduped)."""
    valid = parsed.filter(F.col("error_reason").isNull()).select(
        "e.event_id", "e.transaction_id", "e.status", "e.account_id",
        F.initcap(F.trim("e.merchant_name")).alias("merchant_name"),
        "e.merchant_category", "e.amount", "e.currency", "e.originating_bank",
        "e.province", "e.channel", "e.device_id",
        "event_ts", "kafka_topic", "kafka_partition", "kafka_offset",
    )
    return (
        with_fraud_features(valid)
        .withColumn("amount", F.round("amount", 2))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("_ingested_at", F.current_timestamp())
        .select([f.name for f in SILVER_TRANSACTIONS_SCHEMA])
    )


# ---------------------------------------------------------------------------
# Dedupe
# ---------------------------------------------------------------------------
def latest_per_key(df: DataFrame, key: str | Sequence[str], order_cols: Sequence[str]) -> DataFrame:
    """
    Keep one row per ``key`` (one column or several): the greatest by
    ``order_cols`` (descending).

    Required before MERGE: if two source rows match one target row, Delta
    raises an error (redelivered messages would do exactly that).
    """
    keys = [key] if isinstance(key, str) else list(key)
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
