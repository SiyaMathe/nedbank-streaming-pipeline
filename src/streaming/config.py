"""Table and checkpoint locations, plus runtime settings read from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _uri(path: str | Path) -> str:
    """Spark-friendly absolute path (forward slashes, also on Windows)."""
    if "://" in str(path):
        return str(path)
    return Path(path).resolve().as_posix()


@dataclass(frozen=True)
class LakePaths:
    """Delta table and checkpoint layout under one root (local dir or abfss:// URI)."""

    root: str

    def _p(self, *parts: str) -> str:
        return "/".join([_uri(self.root).rstrip("/"), *parts])

    @property
    def silver_transactions(self) -> str:
        return self._p("silver", "transactions")

    @property
    def fraud_alerts(self) -> str:
        return self._p("silver", "fraud_alerts")

    @property
    def gold_summary(self) -> str:
        return self._p("gold", "transaction_summary_1m")

    @property
    def dead_letter(self) -> str:
        return self._p("quarantine", "dead_letter")

    @property
    def accounts(self) -> str:
        return self._p("silver", "accounts")

    @property
    def metrics_log(self) -> str:
        return self._p("_metrics", "streaming_progress.jsonl")

    def checkpoint(self, query_name: str) -> str:
        return self._p("_checkpoints", query_name)


def _env(name: str, default: str) -> str:
    """Default for a settings field, read when the settings object is created."""
    return field(default_factory=lambda: os.getenv(name, default))


@dataclass(frozen=True)
class KafkaSettings:
    """
    Broker, topics and read limits. Unset fields come from the environment
    *when an instance is created*, not when this module is imported, so a
    variable set after import (by a test or a launcher) still applies.
    """

    bootstrap_servers: str = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    transactions_topic: str = _env("TRANSACTIONS_TOPIC", "sa.transactions.raw")
    dlq_topic: str = _env("DLQ_TOPIC", "sa.transactions.dlq")
    cdc_accounts_topic: str = _env("CDC_ACCOUNTS_TOPIC", "cdc.public.accounts")
    max_offsets_per_trigger: int = field(
        default_factory=lambda: int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "10000"))
    )
    starting_offsets: str = _env("STARTING_OFFSETS", "earliest")
