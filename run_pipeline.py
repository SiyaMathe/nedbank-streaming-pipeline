"""
Local demo, no Docker needed: the real Spark + Delta pipeline over Kafka-shaped files.

    python run_pipeline.py                 # 5,000 events with redeliveries, late and poison messages
    python run_pipeline.py --events 20000 --clean-run

1. The producer writes Kafka-shaped records (key, value, partition, offset) to
   data/landing/transactions, with chaos injected.
2. The streaming job processes them as micro-batches (availableNow trigger):
   dead-letter, MERGE into Silver, fraud alerts, Gold windows.
3. A summary is read back from the Delta tables.

Run it twice without --clean-run: the second run finds nothing new, and the
tables stay as they are.
"""

import argparse
import logging
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

LANDING = "data/landing/transactions"
LAKE = "data/lake"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=5000)
    parser.add_argument("--clean-run", action="store_true", help="delete data/ first")
    parser.add_argument("--no-new-events", action="store_true", help="only (re)run the job")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s | %(levelname)-7s | %(message)s")

    from pyspark.sql import functions as F

    from src.producer.transaction_producer import ChaosConfig, EventGenerator, write_kafka_shaped_files
    from src.streaming.config import LakePaths
    from src.streaming.job import run
    from src.streaming.sources import LandingFileSource
    from src.streaming.spark import build_spark

    if args.clean_run:
        shutil.rmtree("data", ignore_errors=True)

    stats = None
    if not args.no_new_events:
        gen = EventGenerator(
            chaos=ChaosConfig.chaotic(),
            start_time=datetime.now(timezone.utc) - timedelta(minutes=15),
            tick=timedelta(milliseconds=150),
        )
        write_kafka_shaped_files(gen.messages(args.events), LANDING, records_per_file=1000,
                                 file_prefix=f"run{int(time.time())}",
                                 start_offsets=_next_offsets(LANDING))
        stats = gen.stats

    start = time.time()
    spark = build_spark("sa-transactions-local")
    run(spark, LandingFileSource(LANDING), LAKE, once=True).await_all()
    elapsed = time.time() - start

    paths = LakePaths(LAKE)
    read = lambda p: spark.read.format("delta").load(p)
    silver, dlq = read(paths.silver_transactions), read(paths.dead_letter)
    statuses = {r["status"]: r["count"] for r in silver.groupBy("status").count().collect()}
    reasons = {r["error_reason"]: r["count"] for r in dlq.groupBy("error_reason").count().collect()}
    gold = read(paths.gold_summary)
    versions = spark.sql(f"DESCRIBE HISTORY delta.`{paths.silver_transactions}`").count()

    line = "=" * 64
    print(f"\n{line}\n  SA transactions streaming: local run ({elapsed:.1f}s)\n{line}")
    if stats:
        print(f"  Produced        : {sum(stats.values()):,} messages  {stats}")
    print(f"  Silver rows     : {silver.count():,} transactions  {statuses}")
    print(f"  Fraud alerts    : {read(paths.fraud_alerts).count():,}")
    print(f"  Dead-lettered   : {dlq.count():,}  {reasons}")
    print(f"  Gold windows    : {gold.select('window_start').distinct().count():,} finalised minutes "
          f"({gold.count():,} rows); later minutes stay open until the watermark passes")
    print(f"  Silver versions : {versions} Delta commits (DESCRIBE HISTORY)")
    print(f"  Metrics log     : {paths.metrics_log}")
    print(line)
    top = (silver.filter("is_high_risk").orderBy(F.desc("fraud_score"))
           .select("merchant_name", "merchant_category", "amount", "currency", "fraud_score").limit(5))
    top.show(truncate=False)
    spark.stop()
    return 0


def _next_offsets(landing: str) -> dict:
    """Continue each partition's offsets after files already in the landing dir."""
    import json

    nxt = {0: 0, 1: 0, 2: 0}
    for f in Path(landing).glob("*.json"):
        for line in f.read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            nxt[r["partition"]] = max(nxt[r["partition"]], r["offset"] + 1)
    return nxt


if __name__ == "__main__":
    sys.exit(main())
