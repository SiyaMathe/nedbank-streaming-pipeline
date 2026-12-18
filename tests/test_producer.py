"""The chaos the producer injects is what the exactly-once tests rely on, so pin it down."""

import json
import os
from collections import Counter
from datetime import datetime, timedelta, timezone

from src.producer.transaction_producer import (
    ChaosConfig,
    EventGenerator,
    partition_for,
    write_kafka_shaped_files,
)

T0 = datetime(2026, 1, 15, 8, 0, tzinfo=timezone.utc)


def _gen(**chaos):
    return EventGenerator(chaos=ChaosConfig(**chaos), seed=7, start_time=T0)


def test_messages_keyed_by_account():
    for key, value in _gen().messages(200):
        assert key == json.loads(value)["account_id"]


def test_lifecycle_updates_reuse_transaction_id():
    events = [json.loads(v) for _, v in _gen(update_rate=0.4).messages(500)]
    per_txn = Counter(e["transaction_id"] for e in events)
    assert any(n > 1 for n in per_txn.values())
    assert {e["status"] for e in events} >= {"AUTHORISED", "SETTLED"}
    # every event has its own id
    assert len({e["event_id"] for e in events}) == len(events)


def test_duplicates_are_verbatim_redeliveries():
    msgs = list(_gen(duplicate_rate=0.2).messages(500))
    dupes = [m for m, n in Counter(msgs).items() if n > 1]
    assert dupes, "expected redelivered messages"


def test_late_events_arrive_after_newer_status():
    gen = _gen(update_rate=0.0, late_rate=0.3)
    events = [json.loads(v) for _, v in gen.messages(300)]
    assert gen.stats["late"] > 0
    seen_settled = set()
    late = 0
    for e in events:
        if e["status"] == "SETTLED":
            seen_settled.add(e["transaction_id"])
        elif e["status"] == "AUTHORISED" and e["transaction_id"] in seen_settled:
            late += 1
    assert late == gen.stats["late"]


def test_malformed_messages_are_injected():
    gen = _gen(malformed_rate=0.2)
    bad = 0
    for _, v in gen.messages(300):
        try:
            e = json.loads(v)
        except json.JSONDecodeError:
            bad += 1
            continue
        if "transaction_id" not in e or e["amount"] <= 0 or e["event_time"] == "yesterday-ish":
            bad += 1
    assert bad == gen.stats["malformed"] > 0


def test_simulated_clock_advances_event_time():
    events = [json.loads(v) for _, v in _gen(update_rate=0.0).messages(100)]
    times = [datetime.fromisoformat(e["event_time"]) for e in events]
    assert times == sorted(times)
    assert times[-1] - times[0] >= timedelta(seconds=4)


def test_partitioning_is_stable():
    assert partition_for("ACC123456", 3) == partition_for("ACC123456", 3)


def test_kafka_shaped_files_have_contiguous_offsets(tmp_path):
    msgs = list(_gen().messages(250))
    nxt = write_kafka_shaped_files(msgs, str(tmp_path), partitions=3, records_per_file=100)
    records = [json.loads(line) for f in sorted(tmp_path.glob("*.json")) for line in f.read_text().splitlines()]
    assert len(records) == 250 and len(list(tmp_path.glob("*.json"))) == 3
    for p in range(3):
        offs = [r["offset"] for r in records if r["partition"] == p]
        assert offs == list(range(len(offs)))
        assert nxt[p] == len(offs)


def test_files_get_strictly_increasing_modification_times(tmp_path):
    """Spark reads files in mtime order, so a tie could replay them out of order."""
    def mtime_ms(path):
        return path.stat().st_mtime_ns // 1_000_000

    msgs = list(_gen().messages(20))
    write_kafka_shaped_files(msgs[:10], str(tmp_path), records_per_file=1, file_prefix="b")
    first = sorted(tmp_path.glob("b-*.json"))
    # Push the newest file ahead of the clock: a later call must still land after it.
    ahead = mtime_ms(first[-1]) + 60_000
    os.utime(first[-1], ns=(ahead * 1_000_000, ahead * 1_000_000))
    write_kafka_shaped_files(msgs[10:], str(tmp_path), records_per_file=1, file_prefix="a")

    times = [mtime_ms(f) for f in first + sorted(tmp_path.glob("a-*.json"))]
    assert len(times) >= 20
    assert all(earlier < later for earlier, later in zip(times, times[1:]))
