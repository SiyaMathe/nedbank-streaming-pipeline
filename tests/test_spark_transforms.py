"""Parsing, validation (dead-letter reasons), fraud scoring parity and dedupe."""

import json
import random

import pytest

from src.producer.transaction_producer import generate_transaction
from src.reference.pandas_reference import compute_fraud_features
from src.streaming.dead_letter import to_dead_letters
from src.streaming.transforms import latest_per_key, parse_transactions, to_silver
from tests.conftest import kafka_rows

pytestmark = pytest.mark.spark


def _event(**overrides):
    e = generate_transaction()
    e.update(overrides)
    return e


def test_valid_event_has_no_error(spark):
    parsed = parse_transactions(kafka_rows(spark, [_event()]))
    assert parsed.select("error_reason").first()[0] is None
    assert to_silver(parsed).count() == 1


@pytest.mark.parametrize(
    "value, reason",
    [
        ('{"transaction_id": "T1", "amount": ', "malformed_json"),
        ("not json at all", "malformed_json"),
        (None, "empty_payload"),
    ],
)
def test_unparseable_payloads(spark, value, reason):
    parsed = parse_transactions(kafka_rows(spark, [("ACC1", value)]))
    assert parsed.select("error_reason").first()[0] == reason


@pytest.mark.parametrize(
    "field, value, reason",
    [
        ("event_id", None, "missing_field:event_id"),
        ("transaction_id", None, "missing_field:transaction_id"),
        ("account_id", None, "missing_field:account_id"),
        ("amount", None, "invalid_amount:missing"),
        ("amount", -10.0, "invalid_amount:non_positive"),
        ("amount", 0.0, "invalid_amount:non_positive"),
        ("event_time", "yesterday-ish", "invalid_event_time"),
        ("status", "PENDING???", "unsupported_status"),
    ],
)
def test_validation_reasons(spark, field, value, reason):
    e = _event()
    if value is None:
        e.pop(field)
    else:
        e[field] = value
    parsed = parse_transactions(kafka_rows(spark, [("ACC1", json.dumps(e))]))
    assert parsed.select("error_reason").first()[0] == reason


def test_wrong_type_goes_to_dead_letter(spark):
    e = _event()
    e["amount"] = "lots"
    parsed = parse_transactions(kafka_rows(spark, [("ACC1", json.dumps(e))]))
    assert parsed.select("error_reason").first()[0] is not None


def test_dead_letter_rows_keep_source_position_and_payload(spark):
    rows = kafka_rows(spark, [_event(), ("ACC9", "garbage")], partition=2, start_offset=40)
    dl = to_dead_letters(parse_transactions(rows)).collect()
    assert len(dl) == 1
    assert (dl[0].source_partition, dl[0].source_offset, dl[0].raw_value) == (2, 41, "garbage")
    assert dl[0].error_reason == "malformed_json"


def test_fraud_scores_match_reference_implementation(spark):
    """The Spark rules and the pure-Python rules must agree on every record."""
    random.seed(11)
    events = [generate_transaction(force_fraud=random.random() < 0.5) for _ in range(400)]
    events += [
        _event(currency="USD", device_id=None, channel="Online", amount=100.0),
        _event(merchant_category="ATM Withdrawal", amount=3000.01, currency="ZAR"),
        _event(merchant_category="Gambling", amount=5000.0, currency="ZAR"),
    ]
    silver = {r.event_id: r for r in to_silver(parse_transactions(kafka_rows(spark, events))).collect()}
    assert len(silver) == len(events)
    for e in events:
        ref, row = compute_fraud_features(e), silver[e["event_id"]]
        assert row.fraud_score == pytest.approx(ref["fraud_score"]), e
        assert row.is_high_risk == ref["is_high_risk"]
        assert row.requires_review == ref["requires_review"]
        assert row.flag_foreign_currency == ref["foreign_currency"]


def test_latest_per_key_keeps_highest_order(spark):
    df = spark.createDataFrame(
        [("T1", 1, 5), ("T1", 3, 1), ("T1", 3, 2), ("T2", 1, 1)], "k string, ts int, off int"
    )
    out = {r.k: (r.ts, r.off) for r in latest_per_key(df, "k", ["ts", "off"]).collect()}
    assert out == {"T1": (3, 2), "T2": (1, 1)}


def test_latest_per_key_accepts_a_composite_key(spark):
    df = spark.createDataFrame(
        [("t", 0, 7, "a"), ("t", 0, 7, "b"), ("t", 1, 7, "c")], "topic string, part int, off int, v string"
    )
    out = latest_per_key(df, ["topic", "part", "off"], ["v"]).orderBy("part").collect()
    assert [(r.part, r.v) for r in out] == [(0, "b"), (1, "c")]
