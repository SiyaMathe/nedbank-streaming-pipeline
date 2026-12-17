import json
import time

import pytest

from src.producer.transaction_producer import EventGenerator, write_kafka_shaped_files
from src.streaming.job import AVAILABLE_NOW, start_transaction_queries
from src.streaming.monitoring import BatchMetrics, BatchMetricsListener, _lag
from src.streaming.sources import LandingFileSource

pytestmark = pytest.mark.spark


class _Src:
    def __init__(self, metrics):
        self.metrics = metrics


def test_lag_reads_kafka_source_metrics():
    assert _lag([_Src({"maxOffsetsBehindLatest": "1200", "avgOffsetsBehindLatest": "400.0"})]) == 1200
    assert _lag([_Src({})]) is None
    assert _lag([]) is None


def test_listener_records_each_micro_batch(spark, lake, tmp_path):
    landing = tmp_path / "landing"
    write_kafka_shaped_files(EventGenerator(seed=1).messages(300), str(landing), records_per_file=100)

    listener = BatchMetricsListener(lake.metrics_log)
    spark.streams.addListener(listener)
    try:
        (q,) = start_transaction_queries(LandingFileSource(str(landing)).read(spark), lake,
                                         trigger=AVAILABLE_NOW, gold=False)
        q.awaitTermination()
        # Listener events arrive asynchronously, possibly after stragglers from earlier tests.
        mine = lambda: [r for r in listener.records if r.run_id == str(q.runId)]
        deadline = time.time() + 30
        while sum(r.input_rows for r in mine()) < 300 and time.time() < deadline:
            time.sleep(0.5)
    finally:
        spark.streams.removeListener(listener)

    records = mine()
    assert sum(r.input_rows for r in records) == 300
    assert [r.batch_id for r in records] == list(range(len(records)))
    assert {r.query for r in records} == {"silver_transactions"}
    assert all(r.batch_duration_ms is not None for r in records)
    logged = [BatchMetrics(**json.loads(line)) for line in open(lake.metrics_log, encoding="utf-8")]
    assert [r for r in logged if r.run_id == str(q.runId)] == records


class _Progress:
    name, id, runId, batchId, timestamp = "q", "id-1", "run-1", 4, "2026-01-01T00:00:00.000Z"
    numInputRows, inputRowsPerSecond, processedRowsPerSecond = 120, 40.04, None
    durationMs = {"triggerExecution": 900}
    sources = [_Src({"maxOffsetsBehindLatest": "12"})]


def test_batch_metrics_from_progress():
    m = BatchMetrics.from_progress(_Progress())
    assert m.batch_id == 4 and m.input_rows == 120
    assert m.input_rows_per_sec == 40.0 and m.processed_rows_per_sec == 0.0
    assert m.batch_duration_ms == 900 and m.kafka_max_offsets_behind == 12
    assert BatchMetrics(**json.loads(json.dumps(m.to_dict()))) == m
