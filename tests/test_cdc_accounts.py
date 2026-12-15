"""
Debezium CDC -> Delta MERGE, using hand-built envelopes in exactly the shape
the Postgres connector emits (JsonConverter, schemas disabled).
The live Postgres -> Debezium -> Kafka path is in tests/integration.
"""

import json

import pytest

from src.streaming.cdc import AccountsCdcBatchWriter, active_accounts
from src.streaming.dead_letter import DeltaDeadLetterSink
from tests.conftest import kafka_rows, table

pytestmark = pytest.mark.spark

TOPIC = "cdc.public.accounts"


def row(account_id, **kw):
    base = {
        "account_id": account_id, "customer_name": "Thandi Nkosi", "province": "Gauteng",
        "risk_tier": "LOW", "credit_limit_zar": 25000.0, "status": "ACTIVE",
        "updated_at": "2026-02-01T08:00:00.000000Z",
    }
    return {**base, **kw}


def envelope(op, lsn, before=None, after=None):
    return {
        "before": before, "after": after, "op": op, "ts_ms": 1767000000000 + lsn,
        "source": {"lsn": lsn, "txId": lsn // 10, "ts_ms": 1767000000000 + lsn,
                   "snapshot": "true" if op == "r" else "false", "table": "accounts"},
    }


def msg(env, account_id):
    return (json.dumps({"account_id": account_id}), None if env is None else json.dumps(env))


@pytest.fixture
def apply(spark, lake):
    writer = AccountsCdcBatchWriter(lake.accounts, DeltaDeadLetterSink(lake.dead_letter))
    state = {"batch": 0, "offset": 0}

    def _apply(*envelopes):
        msgs = [msg(e, (e and (e["after"] or e["before"] or {}).get("account_id")) or "?") for e in envelopes]
        writer(kafka_rows(spark, msgs, topic=TOPIC, start_offset=state["offset"]), state["batch"])
        state["batch"] += 1
        state["offset"] += len(msgs)

    return _apply


def accounts(spark, lake):
    return {r["account_id"]: r for r in table(spark, lake.accounts, ["account_id"])}


def test_snapshot_insert_update(spark, lake, apply):
    apply(envelope("r", 100, after=row("A1")), envelope("c", 110, after=row("A2")))
    apply(envelope("u", 120, before=row("A1"), after=row("A1", risk_tier="HIGH", credit_limit_zar=5000.0)))
    acc = accounts(spark, lake)
    assert acc["A1"]["risk_tier"] == "HIGH" and acc["A1"]["credit_limit_zar"] == 5000.0
    assert acc["A1"]["_cdc_op"] == "u" and acc["A1"]["_source_lsn"] == 120
    assert acc["A2"]["_cdc_op"] == "c"


def test_hard_delete_is_captured(spark, lake, apply):
    """The case a watermark (updated_at) extract can never see."""
    apply(envelope("c", 100, after=row("A1")), envelope("c", 101, after=row("A2")))
    apply(envelope("d", 130, before=row("A1")), None)  # delete + Kafka tombstone
    acc = accounts(spark, lake)
    assert acc["A1"]["_is_deleted"] is True
    assert {r.account_id for r in active_accounts(spark, lake.accounts).collect()} == {"A2"}


def test_many_changes_to_one_row_in_one_batch(spark, lake, apply):
    apply(
        envelope("c", 100, after=row("A1")),
        envelope("u", 101, before=row("A1"), after=row("A1", status="FROZEN")),
        envelope("u", 102, before=row("A1"), after=row("A1", status="ACTIVE", risk_tier="MEDIUM")),
    )
    acc = accounts(spark, lake)
    assert len(acc) == 1
    assert (acc["A1"]["status"], acc["A1"]["risk_tier"], acc["A1"]["_source_lsn"]) == ("ACTIVE", "MEDIUM", 102)


def test_stale_event_is_ignored(spark, lake, apply):
    apply(envelope("u", 200, before=row("A1"), after=row("A1", status="CLOSED")))
    apply(envelope("u", 150, before=row("A1"), after=row("A1", status="ACTIVE")))  # older LSN
    assert accounts(spark, lake)["A1"]["status"] == "CLOSED"


def test_deleted_row_is_not_resurrected_by_replayed_insert(spark, lake, apply):
    create = envelope("c", 100, after=row("A1"))
    apply(create)
    apply(envelope("d", 140, before=row("A1")))
    apply(create)  # replay from an old offset
    assert accounts(spark, lake)["A1"]["_is_deleted"] is True
    assert active_accounts(spark, lake.accounts).count() == 0


def test_replay_is_idempotent(spark, lake, apply):
    batch = [envelope("c", 100, after=row("A1")), envelope("u", 105, before=row("A1"), after=row("A1", risk_tier="HIGH"))]
    apply(*batch)
    before = table(spark, lake.accounts, ["account_id"])
    apply(*batch)
    assert table(spark, lake.accounts, ["account_id"]) == before


def test_bad_cdc_events_are_dead_lettered(spark, lake, apply):
    apply(envelope("t", 100, after=row("A1")), envelope("c", 101, after=None))
    reasons = sorted(r["error_reason"] for r in table(spark, lake.dead_letter, ["source_offset"]))
    assert reasons == ["missing_field:account_id", "unsupported_op"]
    assert accounts(spark, lake) == {}
