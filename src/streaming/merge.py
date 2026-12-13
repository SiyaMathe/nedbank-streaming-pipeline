"""
Template Method for every idempotent Delta write in the pipeline.

Silver transactions, fraud alerts, the dead-letter table and the CDC accounts
table are all the same algorithm: shape the batch, keep one row per key, then
``MERGE`` on that key. Only the details differ, so ``IdempotentMergeSink.write``
fixes the order of the steps and subclasses fill in the hooks:

    key_columns          what identifies a row (required)
    prepare(rows)        reshape the batch first (default: unchanged)
    order_columns        newest-first order for the per-key dedupe (default: none)
    target_schema        columns to keep, after the dedupe (default: all)
    update_condition()   when a matched row may be replaced (default: never,
                         which makes the sink insert-only)

Why idempotency is needed: if the driver dies after MERGE commits but before
the checkpoint records the batch as done, Spark re-runs that batch on restart.
Kafka producers with retries also redeliver. A sink built on this class gives
the same table whether a message is seen once or many times.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Optional, Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from src.streaming.transforms import latest_per_key


class IdempotentMergeSink(ABC):
    """A Delta table written by key-based ``MERGE``, so replays are no-ops."""

    #: Newest-first order for keeping one source row per key. Empty means the
    #: batch can never hold two rows for one key, so no dedupe step runs.
    order_columns: Sequence[str] = ()

    #: The target table's schema. When set, the source is projected onto it
    #: after the dedupe, so ordering columns need not be stored in the table.
    target_schema: Optional[StructType] = None

    def __init__(self, path: str) -> None:
        self.path = path

    # -- hooks -------------------------------------------------------------
    @property
    @abstractmethod
    def key_columns(self) -> Sequence[str]:
        """Columns that identify one row in the target table."""

    def prepare(self, rows: DataFrame) -> DataFrame:
        """Reshape the incoming batch into the target table's rows."""
        return rows

    def update_condition(self) -> Optional[str]:
        """SQL condition (``t`` = target, ``s`` = source) for replacing a matched row. None: never."""
        return None

    # -- template ----------------------------------------------------------
    def merge_condition(self) -> str:
        return " AND ".join(f"t.{c} = s.{c}" for c in self.key_columns)

    def deduplicate(self, rows: DataFrame) -> DataFrame:
        """
        One row per key. Without it, two source rows matching one target row
        make Delta raise an error, and a redelivered message does exactly that.
        """
        if not self.order_columns:
            return rows
        return latest_per_key(rows, self.key_columns, self.order_columns)

    def write(self, rows: DataFrame, batch_id: int) -> None:
        """The fixed algorithm: prepare, dedupe, project, MERGE. Subclasses override hooks, not this."""
        source = self.deduplicate(self.prepare(rows))
        if self.target_schema is not None:
            source = source.select([f.name for f in self.target_schema])
        merge = (
            DeltaTable.forPath(rows.sparkSession, self.path)
            .alias("t")
            .merge(source.alias("s"), self.merge_condition())
        )
        condition = self.update_condition()
        if condition is not None:
            merge = merge.whenMatchedUpdateAll(condition=condition)
        merge.whenNotMatchedInsertAll().execute()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.path!r})"
