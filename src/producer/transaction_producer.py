"""
Synthetic SA card-transaction event producer.

Every transaction has a lifecycle, so the same ``transaction_id`` appears on the
topic more than once::

    AUTHORISED  ->  SETTLED        (most transactions)
    AUTHORISED  ->  REVERSED       (a few)

Messages are keyed by ``account_id``, so every event for one transaction lands
on the same partition. That is what gives the consumer a per-key order to rely on.

The optional *chaos* settings inject what a real at-least-once pipeline
sees, so the consumer's exactly-once logic has something to prove itself on:

* ``duplicate_rate``: re-send a message verbatim (producer retry / redelivery)
* ``late_rate``: send a newer status *before* the older one (out-of-order)
* ``malformed_rate``: invalid JSON, missing keys, bad amounts, bad timestamps

Usage::

    # Kafka (docker compose stack running)
    python -m src.producer.transaction_producer --mode kafka --rate 50 --chaos

    # Kafka-shaped files, consumed by the same Spark job without a broker
    python -m src.producer.transaction_producer --mode file --count 5000 --chaos
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import time
import uuid
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional

logger = logging.getLogger(__name__)

Event = dict[str, Any]

SCHEMA_VERSION = "2.0"
DEFAULT_TOPIC = "sa.transactions.raw"

# ---------------------------------------------------------------------------
# SA-realistic data pools
# ---------------------------------------------------------------------------
MERCHANT_CATEGORIES = [
    "Groceries", "Fuel", "Restaurant", "Online Shopping", "ATM Withdrawal",
    "Medical", "Clothing", "Electronics", "Travel", "Insurance", "Utilities",
    "Education", "Entertainment", "Gambling", "Cryptocurrency Exchange",
]
MERCHANTS = {
    "Groceries":      ["Checkers", "Pick n Pay", "Woolworths Food", "Shoprite", "SPAR"],
    "Fuel":           ["Engen", "Shell", "BP", "Caltex", "Total"],
    "Restaurant":     ["Nando's", "Steers", "KFC", "McDonald's", "Ocean Basket"],
    "Online Shopping": ["Takealot", "Amazon SA", "Superbalist", "Bob Shop", "Wantitall"],
    "ATM Withdrawal": ["Bank ATM"],
    "Medical":        ["Dis-Chem", "Clicks", "Netcare", "Mediclinic", "Life Healthcare"],
    "Clothing":       ["H&M", "Zara", "Mr Price", "Truworths", "Edgars"],
    "Electronics":    ["iStore", "Samsung", "Incredible Connection", "HiFi Corp", "Makro"],
    "Travel":         ["FlySafair", "Airlink", "Uber", "Bolt", "Avis"],
    "Insurance":      ["Old Mutual", "Discovery", "Sanlam", "Momentum", "Liberty"],
    "Utilities":      ["Eskom", "City of Cape Town", "Joburg Water", "Telkom", "Vodacom"],
    "Education":      ["UNISA", "Varsity College", "GetSmarter", "Udemy", "Coursera"],
    "Entertainment":  ["Ster-Kinekor", "Nu Metro", "Showmax", "Netflix", "DStv"],
    "Gambling":       ["Sun City", "GrandWest", "Hollywoodbets", "Betway", "Supabets"],
    "Cryptocurrency Exchange": ["Luno", "VALR", "AltCoinTrader", "Binance", "Coinbase"],
}
BANKS = ["ABSA", "FNB", "Standard Bank", "Nedbank", "Capitec", "African Bank", "Investec"]
PROVINCES = ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Limpopo"]
CHANNELS = ["POS", "Online", "ATM", "Mobile App", "Branch"]


def _fraud_amount(category: str) -> float:
    """Anomalously high amount for fraud simulation."""
    base = {
        "ATM Withdrawal": random.uniform(5000, 20000),
        "Online Shopping": random.uniform(8000, 50000),
        "Cryptocurrency Exchange": random.uniform(20000, 200000),
        "Gambling": random.uniform(5000, 30000),
    }.get(category, random.uniform(3000, 25000))
    return round(base, 2)


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def generate_transaction(
    account_id: Optional[str] = None,
    force_fraud: bool = False,
    event_time: Optional[datetime] = None,
) -> Event:
    """
    One new transaction in AUTHORISED state. About 2% are fraud candidates
    (high amounts, risky categories, foreign currency).
    """
    category = random.choice(MERCHANT_CATEGORIES)
    is_fraud_candidate = force_fraud or (random.random() < 0.02)

    if is_fraud_candidate:
        amount = _fraud_amount(category)
        currency = random.choice(["USD", "EUR", "GBP"]) if random.random() < 0.4 else "ZAR"
    else:
        amount = max(1.0, min(round(random.lognormvariate(5.5, 1.0), 2), 2500.0))
        currency = "ZAR"

    ts = event_time or datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),
        "transaction_id": str(uuid.uuid4()),
        "status": "AUTHORISED",
        "account_id": account_id or f"ACC{random.randint(100000, 999999)}",
        "merchant_name": random.choice(MERCHANTS.get(category, ["Unknown Merchant"])),
        "merchant_category": category,
        "amount": amount,
        "currency": currency,
        "originating_bank": random.choice(BANKS),
        "province": random.choice(PROVINCES),
        "channel": random.choice(CHANNELS),
        "device_id": f"DEV{random.randint(1000, 9999)}" if random.random() > 0.3 else None,
        "is_fraud_candidate": is_fraud_candidate,  # ground-truth label for model evaluation
        "event_time": _iso(ts),
        "schema_version": SCHEMA_VERSION,
    }


def status_update(txn: Event, status: str, event_time: datetime) -> Event:
    """
    A later lifecycle event for an existing transaction (new event_id, same
    transaction_id). Its event time is strictly after the previous state's, at
    the millisecond resolution on the wire, as a real settlement would be.
    """
    floor = datetime.fromisoformat(txn["event_time"]) + timedelta(milliseconds=1)
    return {**txn, "event_id": str(uuid.uuid4()), "status": status, "event_time": _iso(max(event_time, floor))}


# ---------------------------------------------------------------------------
# Event stream with optional chaos
# ---------------------------------------------------------------------------
@dataclass
class ChaosConfig:
    update_rate: float = 0.25      # share of emissions that settle/reverse an earlier txn
    duplicate_rate: float = 0.0    # verbatim redelivery of an earlier message
    late_rate: float = 0.0         # newer status emitted before the older one
    malformed_rate: float = 0.0    # poison messages for the dead-letter topic

    @classmethod
    def chaotic(cls) -> "ChaosConfig":
        return cls(update_rate=0.25, duplicate_rate=0.03, late_rate=0.02, malformed_rate=0.01)


MALFORMED_KINDS = ("bad_json", "missing_transaction_id", "negative_amount", "bad_timestamp")


def _malformed(kind: str, ts: datetime) -> tuple[str, str]:
    base = generate_transaction(event_time=ts)
    if kind == "bad_json":
        return base["account_id"], '{"transaction_id": "' + base["transaction_id"] + '", "amount": '
    if kind == "missing_transaction_id":
        base.pop("transaction_id")
    elif kind == "negative_amount":
        base["amount"] = -abs(base["amount"])
    elif kind == "bad_timestamp":
        base["event_time"] = "yesterday-ish"
    return base["account_id"], json.dumps(base)


class EventGenerator:
    """
    Produces ``(key, value)`` message pairs. With ``start_time`` set, event
    time advances on a simulated clock (``tick`` per message), which gives
    file-mode runs realistic 1-minute windows; otherwise wall-clock time is used.
    """

    def __init__(
        self,
        chaos: Optional[ChaosConfig] = None,
        seed: Optional[int] = None,
        start_time: Optional[datetime] = None,
        tick: timedelta = timedelta(milliseconds=50),
    ) -> None:
        self.chaos = chaos or ChaosConfig()
        self.rng = random.Random(seed)
        if seed is not None:
            random.seed(seed)
        self._clock = start_time
        self._tick = tick
        self._open: list[Event] = []          # authorised, not yet settled/reversed
        self._sent: list[tuple[str, str]] = []
        self._pending: list[tuple[str, str]] = []  # late messages waiting to be sent
        self.stats = {"new": 0, "updates": 0, "duplicates": 0, "late": 0, "malformed": 0}

    def _now(self) -> datetime:
        if self._clock is None:
            return datetime.now(timezone.utc)
        self._clock += self._tick
        return self._clock

    def _emit(self, event: Event) -> tuple[str, str]:
        msg = (event["account_id"], json.dumps(event))
        self._sent.append(msg)
        if len(self._sent) > 5000:
            self._sent = self._sent[-2500:]
        return msg

    def next_message(self) -> tuple[str, str]:
        c, r = self.chaos, self.rng.random()

        if self._pending:
            self.stats["late"] += 1
            return self._emit_raw(self._pending.pop(0))

        if r < c.malformed_rate:
            self.stats["malformed"] += 1
            return _malformed(self.rng.choice(MALFORMED_KINDS), self._now())
        r -= c.malformed_rate

        if r < c.duplicate_rate and self._sent:
            self.stats["duplicates"] += 1
            return self.rng.choice(self._sent[-500:])
        r -= c.duplicate_rate

        if r < c.update_rate and self._open:
            txn = self._open.pop(self.rng.randrange(len(self._open)))
            status = "REVERSED" if self.rng.random() < 0.1 else "SETTLED"
            self.stats["updates"] += 1
            return self._emit(status_update(txn, status, self._now()))
        r -= c.update_rate

        ts = self._now()
        txn = generate_transaction(event_time=ts)
        self.stats["new"] += 1
        if r < c.late_rate:
            # The SETTLED event overtakes its own AUTHORISED event on the wire.
            settled = status_update(txn, "SETTLED", ts + timedelta(seconds=1))
            self.stats["updates"] += 1
            self._pending.append((txn["account_id"], json.dumps(txn)))
            return self._emit(settled)
        self._open.append(txn)
        return self._emit(txn)

    def _emit_raw(self, msg: tuple[str, str]) -> tuple[str, str]:
        self._sent.append(msg)
        return msg

    def messages(self, n: int) -> Iterator[tuple[str, str]]:
        for _ in range(n):
            yield self.next_message()
        while self._pending:  # never leave a late message unsent
            yield self.next_message()


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------
def partition_for(key: str, partitions: int) -> int:
    """Stable key -> partition mapping (same idea as Kafka's default partitioner)."""
    return zlib.crc32(key.encode("utf-8")) % partitions


def write_kafka_shaped_files(
    messages: Iterable[tuple[str, str]],
    landing_dir: str,
    topic: str = DEFAULT_TOPIC,
    partitions: int = 3,
    records_per_file: int = 1000,
    start_offsets: Optional[dict[int, int]] = None,
    file_prefix: str = "part",
) -> dict[int, int]:
    """
    Write messages as JSON Lines with Kafka's record shape
    (key, value, topic, partition, offset, timestamp). The Spark job reads
    these with the same code path it uses for a real broker, which lets the
    pipeline and its tests run without Docker. Returns the next offset per partition.

    Spark's file source reads files in modification-time order (milliseconds).
    Files written back to back can tie and be read out of order, which moves the
    watermark early and drops events as late, so each file is stamped at least
    1 ms after the newest one already in the directory.
    """
    out = Path(landing_dir)
    out.mkdir(parents=True, exist_ok=True)
    offsets = dict(start_offsets or {p: 0 for p in range(partitions)})
    buf: list[str] = []
    file_no = len(list(out.glob(f"{file_prefix}-*.json")))
    newest_ms = max((f.stat().st_mtime_ns // 1_000_000 for f in out.glob("*.json")), default=0)

    def flush() -> None:
        nonlocal buf, file_no, newest_ms
        if buf:
            path = out / f"{file_prefix}-{file_no:05d}.json"
            path.write_text("\n".join(buf) + "\n", encoding="utf-8")
            newest_ms = max(path.stat().st_mtime_ns // 1_000_000, newest_ms + 1)
            os.utime(path, ns=(newest_ms * 1_000_000, newest_ms * 1_000_000))
            file_no += 1
            buf = []

    for key, value in messages:
        p = partition_for(key, partitions)
        buf.append(json.dumps({
            "key": key, "value": value, "topic": topic, "partition": p,
            "offset": offsets.setdefault(p, 0), "timestamp": _iso(datetime.now(timezone.utc)),
        }))
        offsets[p] += 1
        if len(buf) >= records_per_file:
            flush()
    flush()
    return offsets


def send_to_kafka(messages: Iterable[tuple[str, str]], bootstrap_servers: str, topic: str) -> int:
    """Synchronously publish messages (used by the integration tests and demo)."""
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
        linger_ms=5,
    )
    n = 0
    try:
        for key, value in messages:
            producer.send(topic, key=key, value=value)
            n += 1
        producer.flush()
    finally:
        producer.close()
    return n


def produce_to_kafka(topic: str, bootstrap_servers: str, rate_per_second: int, chaos: ChaosConfig) -> None:
    """Continuously publish events at roughly ``rate_per_second`` until Ctrl+C."""
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
        linger_ms=5,
        compression_type="gzip",
    )
    gen = EventGenerator(chaos=chaos)
    interval = 1.0 / rate_per_second
    sent = 0
    logger.info("Producing ~%s events/s to '%s' at %s", rate_per_second, topic, bootstrap_servers)
    try:
        while True:
            key, value = gen.next_message()
            producer.send(topic, key=key, value=value)
            sent += 1
            if sent % 500 == 0:
                logger.info("Sent %s | %s", f"{sent:,}", gen.stats)
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("Stopped after %s events | %s", f"{sent:,}", gen.stats)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
    parser = argparse.ArgumentParser(description="SA transaction event producer")
    parser.add_argument("--mode", choices=["kafka", "file"], default="file")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rate", type=int, default=20, help="events/second (kafka mode)")
    parser.add_argument("--count", type=int, default=5000, help="events (file mode)")
    parser.add_argument("--output", default="data/landing/transactions", help="landing dir (file mode)")
    parser.add_argument("--chaos", action="store_true", help="inject duplicates, late and malformed events")
    args = parser.parse_args()

    chaos = ChaosConfig.chaotic() if args.chaos else ChaosConfig()
    if args.mode == "kafka":
        produce_to_kafka(args.topic, args.bootstrap_servers, args.rate, chaos)
    else:
        gen = EventGenerator(chaos=chaos, start_time=datetime.now(timezone.utc) - timedelta(minutes=10))
        write_kafka_shaped_files(gen.messages(args.count), args.output, topic=args.topic)
        logger.info("Wrote %s messages to %s | %s", f"{args.count:,}", args.output, gen.stats)
