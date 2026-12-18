"""
Micro-batch monitoring: an Observer on Spark's streaming queries.

Spark is the subject. ``BatchMetricsListener`` subscribes through
``spark.streams.addListener`` and is notified when a query starts, finishes
a micro-batch, or terminates; the queries never know it exists. For every
completed batch it records a ``BatchMetrics`` (rows in, processing rate,
batch duration and, for Kafka sources, consumer lag) to the log and to a
JSON Lines file a dashboard or alert can tail. A warning fires when lag
passes a threshold, the usual first sign a job is falling behind.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable, Optional

from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)

logger = logging.getLogger("streaming.monitor")


def _lag(sources: Optional[Iterable[Any]]) -> Optional[int]:
    """Max ``offsetsBehindLatest`` across Kafka sources, if any reported it."""
    lags: list[int] = []
    for s in sources or []:
        metrics = getattr(s, "metrics", None) or {}
        if "maxOffsetsBehindLatest" in metrics:
            try:
                lags.append(int(float(metrics["maxOffsetsBehindLatest"])))
            except (TypeError, ValueError):
                pass
    return max(lags) if lags else None


@dataclass(frozen=True)
class BatchMetrics:
    """One completed micro-batch, as recorded and written to the JSON Lines log."""

    query: Optional[str]
    query_id: str
    run_id: str
    batch_id: int
    timestamp: str
    input_rows: int
    input_rows_per_sec: float
    processed_rows_per_sec: float
    batch_duration_ms: Optional[int]
    kafka_max_offsets_behind: Optional[int]

    @classmethod
    def from_progress(cls, p: Any) -> BatchMetrics:
        """Build from a ``StreamingQueryProgress``."""
        return cls(
            query=p.name,
            query_id=str(p.id),
            run_id=str(p.runId),
            batch_id=p.batchId,
            timestamp=p.timestamp,
            input_rows=p.numInputRows,
            input_rows_per_sec=round(p.inputRowsPerSecond or 0.0, 1),
            processed_rows_per_sec=round(p.processedRowsPerSecond or 0.0, 1),
            batch_duration_ms=(p.durationMs or {}).get("triggerExecution"),
            kafka_max_offsets_behind=_lag(p.sources),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class BatchMetricsListener(StreamingQueryListener):
    def __init__(self, metrics_path: Optional[str] = None, lag_warning_threshold: int = 50_000):
        super().__init__()
        self.metrics_path = metrics_path
        self.lag_warning_threshold = lag_warning_threshold
        self.records: list[BatchMetrics] = []
        self.terminated: set[str] = set()
        self._lock = threading.Lock()
        if metrics_path and "://" not in metrics_path:
            Path(metrics_path).parent.mkdir(parents=True, exist_ok=True)

    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        logger.info("query started: %s (%s)", event.name, event.id)

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        m = BatchMetrics.from_progress(event.progress)
        with self._lock:
            self.records.append(m)
            if self.metrics_path and "://" not in self.metrics_path:
                with open(self.metrics_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(m.to_dict()) + "\n")

        lag = m.kafka_max_offsets_behind
        logger.info(
            "[%s] batch=%s rows=%s duration=%sms rate=%s/s lag=%s",
            m.query, m.batch_id, m.input_rows, m.batch_duration_ms, m.processed_rows_per_sec, lag,
        )
        if lag is not None and lag > self.lag_warning_threshold:
            logger.warning("[%s] consumer lag %s exceeds %s", m.query, lag, self.lag_warning_threshold)

    def onQueryIdle(self, event: QueryIdleEvent) -> None:  # Spark 3.5+
        pass

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        with self._lock:
            self.terminated.add(str(event.id))
        if event.exception:
            logger.error("query %s failed: %s", event.id, event.exception)
        else:
            logger.info("query terminated: %s", event.id)

    def wait_for_terminations(self, query_ids: Iterable[object], timeout: float = 15.0) -> bool:
        """
        Listener events arrive asynchronously over py4j. Before stopping Spark,
        wait until every query's termination event has been delivered, so the
        last batch's metrics are recorded and nothing calls back into a closed gateway.
        """
        wanted = {str(q) for q in query_ids}
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                if wanted <= self.terminated:
                    return True
            time.sleep(0.2)
        return False
