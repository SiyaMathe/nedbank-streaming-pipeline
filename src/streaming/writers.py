"""
The ``foreachBatch`` callback, written once as a Template Method.

Every stream in the pipeline handles a micro-batch the same way:

    parse the Kafka-shaped rows  ->  dead-letter the invalid ones
                                 ->  write the valid ones to each sink

``MicroBatchWriter.__call__`` fixes that order, the caching and the logging.
A stream supplies two steps: ``parse`` (raw rows -> rows with ``error_reason``)
and ``valid_rows`` (parsed rows -> the sinks' input), plus its list of sinks.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Protocol, Sequence

from pyspark.sql import DataFrame

from src.streaming.dead_letter import to_dead_letters

logger = logging.getLogger(__name__)


class BatchSink(Protocol):
    """Anything a micro-batch can be written to."""

    def write(self, rows: DataFrame, batch_id: int) -> None: ...


class MicroBatchWriter(ABC):
    """Parse, dead-letter, then write valid rows to every sink, in that order."""

    #: Label used in the per-batch log line.
    name: str = "batch"

    def __init__(self, dead_letter_sink: BatchSink, sinks: Sequence[BatchSink]) -> None:
        self.dead_letter_sink = dead_letter_sink
        self.sinks = tuple(sinks)

    @abstractmethod
    def parse(self, raw: DataFrame) -> DataFrame:
        """Kafka-shaped rows -> parsed rows with an ``error_reason`` (NULL when valid)."""

    @abstractmethod
    def valid_rows(self, parsed: DataFrame) -> DataFrame:
        """Parsed rows that passed validation, in the shape the sinks expect."""

    def dead_letters(self, parsed: DataFrame) -> DataFrame:
        """Invalid rows in the dead-letter shape. Shared by every stream."""
        return to_dead_letters(parsed)

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        # No batch_df.isEmpty() here: that extra scan is counted in the query's
        # numInputRows and would overstate throughput in the monitoring.
        parsed = self.parse(batch_df).persist()
        try:
            bad = self.dead_letters(parsed).persist()
            n_bad = bad.count()
            if n_bad:
                self.dead_letter_sink.write(bad, batch_id)
            bad.unpersist()

            rows = self.valid_rows(parsed).persist()
            n_rows = rows.count()
            if n_rows:
                for sink in self.sinks:
                    sink.write(rows, batch_id)
            rows.unpersist()
            logger.info("[%s batch %s] rows=%s dead_lettered=%s", self.name, batch_id, n_rows, n_bad)
        finally:
            parsed.unpersist()
