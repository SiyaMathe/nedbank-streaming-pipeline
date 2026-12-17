"""
Log-based CDC, end to end: Postgres -> Debezium -> Kafka -> Spark -> Delta.

Needs the compose stack with the connector registered:
    docker compose -f docker/docker-compose.yml up -d --wait
    python scripts/register_cdc_connector.py
"""

import json
import os
import shutil
import time
import uuid

import pytest
import requests

from src.streaming.cdc import active_accounts
from src.streaming.config import KafkaSettings
from src.streaming.job import AVAILABLE_NOW, start_accounts_cdc_query
from src.streaming.sources import KafkaSource
from tests.conftest import KAFKA_BOOTSTRAP, REQUIRE_INTEGRATION, broker_reachable, table

CONNECT_URL = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083")
PG_DSN = os.getenv("PG_DSN", "host=localhost port=5432 dbname=core_banking user=bank password=bank")
TOPIC = "cdc.public.accounts"


def _connector_running() -> bool:
    try:
        s = requests.get(f"{CONNECT_URL}/connectors/accounts-cdc/status", timeout=3).json()
        return s["connector"]["state"] == "RUNNING"
    except Exception:
        return False


pytestmark = [
    pytest.mark.integration,
    pytest.mark.spark,
    pytest.mark.skipif(not REQUIRE_INTEGRATION and not (broker_reachable(KAFKA_BOOTSTRAP) and _connector_running()),
                       reason="needs Kafka + Debezium connector 'accounts-cdc'"),
]


def wait_for_cdc(predicate, timeout=60):
    """Read the CDC topic until ``predicate(events)`` holds; events are (key, value-dict|None)."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=1000)
    events, deadline = [], time.time() + timeout
    try:
        while time.time() < deadline:
            for m in consumer:
                events.append((json.loads(m.key), json.loads(m.value) if m.value else None))
            if predicate(events):
                return events
    finally:
        consumer.close()
    raise AssertionError("CDC events did not arrive in time")


def run(spark, lake):
    settings = KafkaSettings(bootstrap_servers=KAFKA_BOOTSTRAP, starting_offsets="earliest")
    q = start_accounts_cdc_query(KafkaSource.from_settings(settings, TOPIC).read(spark), lake, trigger=AVAILABLE_NOW)
    q.awaitTermination()
    assert q.exception() is None


def test_insert_update_delete_flow_into_delta(spark, lake):
    import psycopg

    tag = uuid.uuid4().hex[:6].upper()
    keep, change, drop = f"IT{tag}1", f"IT{tag}2", f"IT{tag}3"
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        for acc in (keep, change, drop):
            conn.execute(
                "INSERT INTO accounts (account_id, customer_name, province, credit_limit_zar) "
                "VALUES (%s, 'Integration Test', 'Gauteng', 10000)", (acc,))
        conn.execute("UPDATE accounts SET risk_tier='MEDIUM', updated_at=now() WHERE account_id=%s", (change,))
        conn.execute("UPDATE accounts SET risk_tier='HIGH', credit_limit_zar=2500, updated_at=now() "
                     "WHERE account_id=%s", (change,))
        conn.execute("DELETE FROM accounts WHERE account_id=%s", (drop,))

    wait_for_cdc(lambda evs: any(v and v["op"] == "d" and v["before"]["account_id"] == drop for _, v in evs))

    run(spark, lake)
    acc = {r["account_id"]: r for r in table(spark, lake.accounts, ["account_id"])}

    assert acc["ACC100001"]["_cdc_op"] in {"r", "c", "u"}, "seed rows arrive via the initial snapshot"
    assert acc[keep]["_is_deleted"] is False
    assert (acc[change]["risk_tier"], acc[change]["credit_limit_zar"]) == ("HIGH", 2500.0)
    assert acc[drop]["_is_deleted"] is True, "hard DELETE in Postgres is captured"
    active = {r.account_id for r in active_accounts(spark, lake.accounts).collect()}
    assert keep in active and change in active and drop not in active

    # Fresh checkpoint, replay the whole topic: same table
    before = table(spark, lake.accounts, ["account_id"])
    shutil.rmtree(lake.checkpoint("accounts_cdc"))
    run(spark, lake)
    assert table(spark, lake.accounts, ["account_id"]) == before
