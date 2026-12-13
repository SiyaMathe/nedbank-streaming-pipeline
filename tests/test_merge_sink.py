"""
The IdempotentMergeSink template, exercised through a minimal subclass.
The condition-building tests need no Spark session.
"""

import pytest
from delta.tables import DeltaTable

from src.streaming.merge import IdempotentMergeSink
from tests.conftest import table


class Versioned(IdempotentMergeSink):
    key_columns = ("id",)
    order_columns = ("version",)

    def update_condition(self):
        return "s.version > t.version"


class InsertOnly(IdempotentMergeSink):
    key_columns = ("topic", "offset")


def test_merge_condition_joins_every_key_column():
    assert InsertOnly("x").merge_condition() == "t.topic = s.topic AND t.offset = s.offset"


def test_defaults_make_an_insert_only_sink_without_dedupe():
    sink = InsertOnly("x")
    assert sink.update_condition() is None
    assert sink.order_columns == ()


def test_key_columns_are_required():
    class NoKey(IdempotentMergeSink):
        pass

    with pytest.raises(TypeError):
        NoKey("x")


@pytest.fixture
def versioned(spark, tmp_path):
    path = (tmp_path / "versioned").as_posix()
    DeltaTable.create(spark).location(path).addColumn("id", "STRING").addColumn("version", "INT").execute()
    return Versioned(path)


@pytest.mark.spark
def test_write_dedupes_then_keeps_the_newest_version(spark, versioned):
    rows = lambda data: spark.createDataFrame(data, "id string, version int")
    versioned.write(rows([("a", 1), ("a", 3), ("b", 1)]), 0)
    versioned.write(rows([("a", 2), ("b", 2)]), 1)  # "a" is stale, "b" is newer
    assert table(spark, versioned.path, ["id"]) == [{"id": "a", "version": 3}, {"id": "b", "version": 2}]


@pytest.mark.spark
def test_replaying_a_batch_is_a_noop(spark, versioned):
    batch = spark.createDataFrame([("a", 1), ("b", 1)], "id string, version int")
    versioned.write(batch, 0)
    before = table(spark, versioned.path, ["id"])
    versioned.write(batch, 0)
    assert table(spark, versioned.path, ["id"]) == before


@pytest.mark.spark
def test_target_schema_drops_ordering_columns_after_the_dedupe(spark, tmp_path):
    from pyspark.sql.types import StringType, StructField, StructType

    class Projected(IdempotentMergeSink):
        key_columns = ("id",)
        order_columns = ("version",)
        target_schema = StructType([StructField("id", StringType())])

    path = (tmp_path / "projected").as_posix()
    DeltaTable.create(spark).location(path).addColumn("id", "STRING").execute()
    Projected(path).write(spark.createDataFrame([("a", 1), ("a", 2)], "id string, version int"), 0)
    assert table(spark, path, ["id"]) == [{"id": "a"}]
