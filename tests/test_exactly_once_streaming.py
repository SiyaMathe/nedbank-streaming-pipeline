"""
Exactly-once, end to end, with real streaming queries and checkpoints.

The source is a landing directory of Kafka-shaped records (key, value, topic,
partition, offset), consumed through the same code the Kafka source uses.
The producer injects redeliveries, late events and poison messages.

Each test runs the pipeline, then repeats it in a way that would corrupt a
naive sink, and asserts the Delta tables are byte-for-byte the same:

  1. restart from the checkpoint          -> nothing reprocessed, same tables
  2. crash after MERGE, before checkpoint -> batch re-run, same tables
  3. fresh checkpoint, same offsets       -> everything re-run, same tables
"""

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest

from src.producer.transaction_producer import ChaosConfig, EventGenerator, write_kafka_shaped_files
from src.streaming.job import AVAILABLE_NOW, start_transaction_queries
from src.streaming.sources import LandingFileSource
from tests.conftest import table

pytestmark = pytest.mark.spark

T0 = datetime(2026, 5, 4, 12, 0, tzinfo=timezone.utc)
MERGE_TABLES = [
    ("silver_transactions", ["transaction_id"]),
    ("fraud_alerts", ["transaction_id"]),
    ("dead_letter", ["source_partition", "source_offset"]),
]


@pytest.fixture
def landing(tmp_path):
    gen = EventGenerator(chaos=ChaosConfig.chaotic(), seed=2026, start_time=T0)
    messages = list(gen.messages(1200))
    path = tmp_path / "landing"
    write_kafka_shaped_files(messages, str(path), partitions=3, records_per_file=400)
    return path, messages, gen.stats


def run_pipeline(spark, landing_dir, lake, gold=False):
    queries = start_transaction_queries(
        LandingFileSource(str(landing_dir)).read(spark), lake, trigger=AVAILABLE_NOW, gold=gold
    )
    for q in queries:
        q.awaitTermination()
        assert q.exception() is None
    return queries


def snapshot(spark, lake):
    return {name: table(spark, getattr(lake, name), order) for name, order in MERGE_TABLES}


def expected_state(messages):
    """Ground truth computed in plain Python from what the producer sent."""
    latest, bad_offsets = {}, 0
    for key, value in messages:
        try:
            e = json.loads(value)
            ok = (
                e.get("transaction_id") and e.get("event_id")
                and isinstance(e.get("amount"), (int, float)) and e["amount"] > 0
                and datetime.fromisoformat(e["event_time"])
            )
        except (ValueError, TypeError):
            ok = False
        if not ok:
            bad_offsets += 1
            continue
        ts = datetime.fromisoformat(e["event_time"])
        cur = latest.get(e["transaction_id"])
        if cur is None or ts > cur[0]:
            latest[e["transaction_id"]] = (ts, e["status"])
    return {k: v[1] for k, v in latest.items()}, bad_offsets


def test_final_state_matches_ground_truth(spark, lake, landing):
    landing_dir, messages, stats = landing
    assert stats["duplicates"] and stats["late"] and stats["malformed"], stats
    run_pipeline(spark, landing_dir, lake)

    expected_status, n_bad = expected_state(messages)
    rows = table(spark, lake.silver_transactions, ["transaction_id"])
    assert len(rows) == len(expected_status), "one row per transaction, duplicates collapsed"
    assert {r["transaction_id"]: r["status"] for r in rows} == expected_status
    assert len(table(spark, lake.dead_letter, ["source_offset"])) == n_bad


def test_restart_from_checkpoint_reprocesses_nothing(spark, lake, landing):
    landing_dir, _, _ = landing
    run_pipeline(spark, landing_dir, lake)
    before = snapshot(spark, lake)
    q = run_pipeline(spark, landing_dir, lake)[0]
    assert q.lastProgress is None or q.lastProgress["numInputRows"] == 0
    assert snapshot(spark, lake) == before


def test_crash_between_merge_and_checkpoint_commit(spark, lake, landing):
    """
    Delete the newest commit marker: on restart Spark believes the last batch
    never finished and runs it again against tables that already contain it.
    """
    landing_dir, _, _ = landing
    run_pipeline(spark, landing_dir, lake)
    before = snapshot(spark, lake)

    commits = Path(lake.checkpoint("silver_transactions")) / "commits"
    last = max((p for p in commits.iterdir() if p.name.isdigit()), key=lambda p: int(p.name))
    last.unlink()
    crc = commits / f".{last.name}.crc"
    if crc.exists():
        crc.unlink()

    q = run_pipeline(spark, landing_dir, lake)[0]
    assert q.lastProgress["numInputRows"] > 0, "the uncommitted batch must be re-run"
    assert snapshot(spark, lake) == before


def test_fresh_checkpoint_replay_of_same_offsets(spark, lake, landing):
    """Lost checkpoint / reset to earliest: every message is processed a second time."""
    landing_dir, _, _ = landing
    run_pipeline(spark, landing_dir, lake)
    before = snapshot(spark, lake)

    shutil.rmtree(lake.checkpoint("silver_transactions"))
    run_pipeline(spark, landing_dir, lake)
    assert snapshot(spark, lake) == before


def test_new_data_after_restart_is_applied(spark, lake, landing):
    landing_dir, messages, _ = landing
    run_pipeline(spark, landing_dir, lake)
    n_before = len(table(spark, lake.silver_transactions, ["transaction_id"]))

    more = list(EventGenerator(seed=99, start_time=T0).messages(50))
    write_kafka_shaped_files(more, str(landing_dir), partitions=3, file_prefix="later",
                             start_offsets={0: 10_000, 1: 10_000, 2: 10_000})
    run_pipeline(spark, landing_dir, lake)
    new_ids = {json.loads(v)["transaction_id"] for _, v in more}
    rows = {r["transaction_id"] for r in table(spark, lake.silver_transactions, ["transaction_id"])}
    assert new_ids <= rows
    assert len(rows) == n_before + len(new_ids)
