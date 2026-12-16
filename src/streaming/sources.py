"""
Stream sources as a Strategy.

Every ``StreamSource`` returns the same Kafka-shaped columns (key, value,
topic, partition, offset, timestamp), so everything downstream runs unchanged
against a real broker or a landing directory of Kafka-shaped files. The job
is handed a source and never asks which one it got.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Mapping, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.streaming.config import KafkaSettings
from src.streaming.schemas import KAFKA_RECORD_SCHEMA


class StreamSource(ABC):
    """Where the Kafka-shaped stream comes from."""

    @abstractmethod
    def read(self, spark: SparkSession) -> DataFrame:
        """A streaming DataFrame with ``KAFKA_RECORD_SCHEMA``'s columns."""


class KafkaSource(StreamSource):
    """A Kafka topic. ``extra_options`` carries auth and tuning (``kafka.*`` reader options)."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        starting_offsets: str = "earliest",
        max_offsets_per_trigger: int = 10_000,
        extra_options: Optional[Mapping[str, str]] = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.starting_offsets = starting_offsets
        self.max_offsets_per_trigger = max_offsets_per_trigger
        self.extra_options = dict(extra_options or {})

    @classmethod
    def from_settings(
        cls, settings: KafkaSettings, topic: str, extra_options: Optional[Mapping[str, str]] = None
    ) -> KafkaSource:
        return cls(
            settings.bootstrap_servers,
            topic,
            starting_offsets=settings.starting_offsets,
            max_offsets_per_trigger=settings.max_offsets_per_trigger,
            extra_options=extra_options,
        )

    def options(self) -> dict[str, str]:
        """Every reader option, in one place so it can be checked without Spark."""
        return {
            **self.extra_options,
            "kafka.bootstrap.servers": self.bootstrap_servers,
            "subscribe": self.topic,
            "startingOffsets": self.starting_offsets,
            "maxOffsetsPerTrigger": str(self.max_offsets_per_trigger),
            # Fail loudly if retention deleted offsets we haven't read: silent gaps
            # are worse than a stopped job for a ledger-style table.
            "failOnDataLoss": "true",
        }

    def read(self, spark: SparkSession) -> DataFrame:
        return (
            spark.readStream.format("kafka")
            .options(**self.options())
            .load()
            .select(
                F.col("key").cast("string").alias("key"),
                F.col("value").cast("string").alias("value"),
                "topic", "partition", "offset", "timestamp",
            )
        )

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.bootstrap_servers!r}, {self.topic!r})"


# The Kafka client inside Databricks Runtime is shaded; open-source Spark's is not.
DATABRICKS_PLAIN_LOGIN = "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"
SPARK_PLAIN_LOGIN = "org.apache.kafka.common.security.plain.PlainLoginModule"


def event_hubs_kafka_options(connection_string: str, login_module: str = DATABRICKS_PLAIN_LOGIN) -> dict[str, str]:
    """
    SASL_SSL settings for the Azure Event Hubs Kafka endpoint. The same
    options work for reading (the source) and writing (the DLQ sink).
    """
    jaas = f'{login_module} required username="$ConnectionString" password="{connection_string}";'
    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas,
        "kafka.request.timeout.ms": "60000",
        "kafka.session.timeout.ms": "60000",
    }


class EventHubsSource(KafkaSource):
    """
    An Event Hub read through its Kafka endpoint
    (``<namespace>.servicebus.windows.net:9093``, SASL_SSL).
    The connection string is kept out of ``repr`` so it never reaches a log.
    """

    def __init__(
        self,
        namespace: str,
        topic: str,
        connection_string: str,
        starting_offsets: str = "earliest",
        max_offsets_per_trigger: int = 10_000,
        login_module: str = DATABRICKS_PLAIN_LOGIN,
    ) -> None:
        self.namespace = namespace
        super().__init__(
            self.bootstrap_for(namespace),
            topic,
            starting_offsets=starting_offsets,
            max_offsets_per_trigger=max_offsets_per_trigger,
            extra_options=event_hubs_kafka_options(connection_string, login_module),
        )

    @staticmethod
    def bootstrap_for(namespace: str) -> str:
        return f"{namespace}.servicebus.windows.net:9093"


class LandingFileSource(StreamSource):
    """
    JSON Lines files in Kafka's record shape (see ``write_kafka_shaped_files``).
    Lets the real job and its tests run without a broker.
    """

    def __init__(self, path: str, max_files_per_trigger: int = 1) -> None:
        self.path = path
        self.max_files_per_trigger = max_files_per_trigger

    def read(self, spark: SparkSession) -> DataFrame:
        return (
            spark.readStream.schema(KAFKA_RECORD_SCHEMA)
            .option("maxFilesPerTrigger", self.max_files_per_trigger)
            .json(self.path)
        )

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.path!r})"


# ---------------------------------------------------------------------------
# Function-style helpers, kept while callers move to the classes above
# ---------------------------------------------------------------------------
def kafka_source(
    spark: SparkSession, settings: KafkaSettings, topic: str, extra_options: Optional[dict[str, str]] = None
) -> DataFrame:
    return KafkaSource.from_settings(settings, topic, extra_options).read(spark)


def landing_source(spark: SparkSession, path: str, max_files_per_trigger: int = 1) -> DataFrame:
    return LandingFileSource(path, max_files_per_trigger).read(spark)
