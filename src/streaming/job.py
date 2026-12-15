"""
Streaming job entrypoint: wires sources, writers and checkpoints together.

    # Against the docker compose stack (Kafka + Debezium)
    python -m src.streaming.job --source kafka --with-cdc

    # Against Kafka-shaped files, processing what's there and stopping
    python -m src.streaming.job --source files --landing data/landing/transactions --once

Queries started:
  silver_transactions  foreachBatch: dead-letter -> MERGE Silver -> fraud alerts
  gold_summary_1m      windowed aggregation, append to Delta after the watermark
  accounts_cdc         (with --with-cdc) Debezium topic -> MERGE accounts
"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from src.streaming.cdc import AccountsCdcBatchWriter
from src.streaming.config import KafkaSettings, LakePaths
from src.streaming.gold import gold_window_summary
from src.streaming.monitoring import BatchMetricsListener
from src.streaming.dead_letter import DeadLetterSink, DeltaDeadLetterSink, FanOutDeadLetterSink, KafkaDeadLetterSink
from src.streaming.sinks import TransactionBatchWriter
from src.streaming.sources import kafka_source, landing_source
from src.streaming.tables import ensure_tables

logger = logging.getLogger(__name__)

AVAILABLE_NOW = {"availableNow": True}


@dataclass
class RunningPipeline:
    queries: list[StreamingQuery]
    listener: BatchMetricsListener = field(repr=False)

    def await_all(self) -> None:
        """Block until every query stops (availableNow runs), then let the listener catch up."""
        for q in self.queries:
            q.awaitTermination()
        self.listener.wait_for_terminations(q.id for q in self.queries)
        failed = [q.name for q in self.queries if q.exception() is not None]
        if failed:
            raise RuntimeError(f"streaming queries failed: {failed}")


def start_transaction_queries(
    raw: DataFrame,
    paths: LakePaths,
    dead_letter_sink: Optional[DeadLetterSink] = None,
    trigger: Optional[dict] = None,
    gold: bool = True,
) -> list[StreamingQuery]:
    trigger = trigger or {"processingTime": "10 seconds"}
    dead_letter_sink = dead_letter_sink or DeltaDeadLetterSink(paths.dead_letter)

    queries = [
        raw.writeStream.queryName("silver_transactions")
        .foreachBatch(TransactionBatchWriter(paths, dead_letter_sink))
        .option("checkpointLocation", paths.checkpoint("silver_transactions"))
        .trigger(**trigger)
        .start()
    ]
    if gold:
        queries.append(
            gold_window_summary(raw)
            .writeStream.queryName("gold_summary_1m")
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", paths.checkpoint("gold_summary_1m"))
            .trigger(**trigger)
            .start(paths.gold_summary)
        )
    return queries


def start_accounts_cdc_query(
    raw: DataFrame,
    paths: LakePaths,
    dead_letter_sink: Optional[DeadLetterSink] = None,
    trigger: Optional[dict] = None,
) -> StreamingQuery:
    trigger = trigger or {"processingTime": "10 seconds"}
    dead_letter_sink = dead_letter_sink or DeltaDeadLetterSink(paths.dead_letter)
    return (
        raw.writeStream.queryName("accounts_cdc")
        .foreachBatch(AccountsCdcBatchWriter(paths.accounts, dead_letter_sink))
        .option("checkpointLocation", paths.checkpoint("accounts_cdc"))
        .trigger(**trigger)
        .start()
    )


def run(
    spark: SparkSession,
    source: str,
    lake_root: str,
    landing_dir: Optional[str] = None,
    once: bool = False,
    with_cdc: bool = False,
    settings: Optional[KafkaSettings] = None,
) -> RunningPipeline:
    settings = settings or KafkaSettings()
    paths = LakePaths(lake_root)
    ensure_tables(spark, paths)
    listener = BatchMetricsListener(paths.metrics_log)
    spark.streams.addListener(listener)
    trigger = AVAILABLE_NOW if once else None

    if source == "kafka":
        raw = kafka_source(spark, settings, settings.transactions_topic)
        dlq: DeadLetterSink = FanOutDeadLetterSink(
            DeltaDeadLetterSink(paths.dead_letter),
            KafkaDeadLetterSink(settings.bootstrap_servers, settings.dlq_topic),
        )
    else:
        raw = landing_source(spark, landing_dir or "data/landing/transactions")
        dlq = DeltaDeadLetterSink(paths.dead_letter)

    queries = start_transaction_queries(raw, paths, dlq, trigger)
    if with_cdc:
        if source != "kafka":
            raise SystemExit("--with-cdc needs --source kafka (Debezium publishes to Kafka)")
        cdc_raw = kafka_source(spark, settings, settings.cdc_accounts_topic)
        queries.append(start_accounts_cdc_query(cdc_raw, paths, dlq, trigger))
    return RunningPipeline(queries, listener)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    parser = argparse.ArgumentParser(description="SA transactions streaming job")
    parser.add_argument("--source", choices=["kafka", "files"], default="kafka")
    parser.add_argument("--landing", default="data/landing/transactions")
    parser.add_argument("--lake", default="data/lake")
    parser.add_argument("--once", action="store_true", help="process what's available, then stop")
    parser.add_argument("--with-cdc", action="store_true", help="also run the Debezium accounts stream")
    args = parser.parse_args()

    from src.streaming.spark import build_spark

    spark = build_spark()
    pipeline = run(spark, args.source, args.lake, args.landing, args.once, args.with_cdc)
    try:
        if args.once:
            pipeline.await_all()
        else:
            spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
