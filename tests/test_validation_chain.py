"""The validation Chain of Responsibility, on small static DataFrames."""

import pytest

from src.streaming.validation import NotNull, OneOf, Positive, ValidationChain, ValidationRule


def test_chain_links_rules_in_order():
    a, b, c = NotNull("x", "a"), Positive("x", "b"), OneOf("y", ["k"], "c")
    chain = ValidationChain(a, b, c)
    assert chain.reasons == ["a", "b", "c"]
    assert a._next is b and b._next is c and c._next is None


def test_empty_chain_is_rejected():
    with pytest.raises(ValueError):
        ValidationChain()


def test_then_returns_the_linked_rule_for_fluent_chaining():
    a, b = NotNull("x", "a"), Positive("x", "b")
    assert a.then(b) is b


@pytest.mark.spark
def test_first_failing_rule_supplies_the_reason(spark):
    df = spark.createDataFrame(
        [(None, "k"), (-1, None), (5, "z"), (5, "k")], "x int, y string"
    )
    chain = ValidationChain(NotNull("x", "x_missing"), Positive("x", "x_not_positive"), OneOf("y", ["k"], "bad_y"))
    out = [r.reason for r in df.select(chain.error_reason().alias("reason")).collect()]
    assert out == ["x_missing", "x_not_positive", "bad_y", None]


@pytest.mark.spark
def test_a_new_rule_is_just_a_subclass(spark):
    class ShortString(ValidationRule):
        def __init__(self):
            super().__init__("too_long")

        def failed(self):
            from pyspark.sql import functions as F

            return F.length("y") > 3

    df = spark.createDataFrame([("abcd",), ("ab",)], "y string")
    out = [r.reason for r in df.select(ValidationChain(ShortString()).error_reason().alias("reason")).collect()]
    assert out == ["too_long", None]


def test_transaction_rules_priority():
    from src.streaming.transforms import transaction_rules

    assert transaction_rules().reasons == [
        "empty_payload", "malformed_json", "missing_field:event_id", "missing_field:transaction_id",
        "missing_field:account_id", "invalid_amount:missing", "invalid_amount:non_positive",
        "invalid_event_time", "unsupported_status",
    ]


def test_debezium_rules_priority():
    from src.streaming.cdc import debezium_rules

    assert debezium_rules().reasons == [
        "malformed_json", "unsupported_op", "missing_field:source.lsn", "missing_field:account_id",
    ]
