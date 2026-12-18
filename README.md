# SA Transactions Streaming

**Kafka → Spark Structured Streaming → Delta Lake `MERGE`, plus Debezium CDC from Postgres, with exactly-once results proved by tests.**

[![CI](https://github.com/SiyaMathe/sa-transactions-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/SiyaMathe/sa-transactions-streaming/actions/workflows/ci.yml)
![Python 3.11](https://img.shields.io/badge/python-3.11-blue)
![Spark 3.5](https://img.shields.io/badge/Spark-3.5.7-orange)
![Delta Lake 3.3](https://img.shields.io/badge/Delta_Lake-3.3-00ADD4)
![Kafka 3.9 KRaft](https://img.shields.io/badge/Kafka-3.9_KRaft-black)
![Debezium 2.7](https://img.shields.io/badge/Debezium-2.7-91D443)

A streaming pipeline for synthetic South African card transactions. Every claim below is backed by a test that runs real Spark and Delta, locally and in CI. The integration job also runs real Kafka, Postgres and Debezium.

---

## Architecture

```text
 Producer (synthetic SA card events, keyed by account_id)
   │   AUTHORISED → SETTLED / REVERSED, plus injected redeliveries,
   │   out-of-order events and poison messages
   ▼
 Kafka  sa.transactions.raw  (3 partitions, KRaft)            Postgres  public.accounts
   │                                                             │  WAL (logical)
   │                                                             ▼
   │                                                          Debezium → Kafka  cdc.public.accounts
   ▼                                                             │
 Spark Structured Streaming                                      ▼
   ├─ silver_transactions  (foreachBatch)                     accounts_cdc  (foreachBatch)
   │    validate ──bad──▶ dead letter: Delta table + DLQ topic   dedupe by LSN → MERGE
   │    fraud features (rule-based score)                        inserts, updates, deletes
   │    dedupe per transaction_id → MERGE (newer wins)           (soft delete, no resurrection)
   │    high risk → fraud_alerts (insert-only MERGE)             ▼
   │                                                          Delta  silver/accounts
   └─ gold_summary_1m
        watermark 2 min · dropDuplicatesWithinWatermark(event_id)
        1-min windows · approx_count_distinct · append
        ▼
      Delta  gold/transaction_summary_1m

 StreamingQueryListener: rows, duration, rate, Kafka lag per micro-batch → log + JSONL
```

## Quick start

No Docker needed. This runs the **real** Spark and Delta job over Kafka-shaped files: records with key, value, partition and offset, read by the same code path as the broker.

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                   # needs Java 17
python run_pipeline.py --clean-run
pytest -m "not integration"
```

```text
================================================================
  SA transactions streaming: local run
================================================================
  Produced        : 5,098 messages  {'new': 3524, 'updates': 1281, 'duplicates': 140, 'late': 98, 'malformed': 55}
  Silver rows     : 3,524 transactions  {'AUTHORISED': 2243, 'SETTLED': 1181, 'REVERSED': 100}
  Fraud alerts    : 8
  Dead-lettered   : 55  {'invalid_event_time': 18, 'invalid_amount:non_positive': 14, 'malformed_json': 12, 'missing_field:transaction_id': 11}
  Gold windows    : 10 finalised minutes; later minutes stay open until the watermark passes
```

That run had 3,524 new transactions, and Silver ended with 3,524 rows. The 140 redeliveries and 98 late events changed nothing they shouldn't have, and every one of the 55 poison messages went to the dead-letter table with a reason. Run `python run_pipeline.py --no-new-events` afterwards: it processes nothing, and the tables are unchanged.

### Full stack: Kafka, Postgres and Debezium

```bash
docker compose -f docker/docker-compose.yml up -d --wait     # Kafka (KRaft), Postgres, Kafka Connect
docker compose -f docker/docker-compose.yml run --rm kafka-init
python scripts/register_cdc_connector.py                     # Debezium Postgres connector
python -m src.producer.transaction_producer --mode kafka --rate 50 --chaos
python -m src.streaming.job --source kafka --with-cdc        # Ctrl+C to stop
pytest -m integration                                        # end-to-end against the stack
```

Add `--profile ui` to the compose command for Kafka UI on <http://localhost:8080>.

---

## How exactly-once works here

Spark's checkpoint gives at-least-once delivery into `foreachBatch`. Spark re-runs a batch if the driver dies after the sink commits but before the checkpoint does, and Kafka producers with retries redeliver. Exactly-once *table state* comes from making every write idempotent:

```python
# src/streaming/sinks.py: the template in merge.py runs dedupe -> MERGE; this class fills in the details
class SilverTransactionsSink(IdempotentMergeSink):
    key_columns = ("transaction_id",)                  # MERGE ON t.transaction_id = s.transaction_id
    order_columns = ("event_ts", "kafka_offset")       # 1. dedupe the batch: newest event per key

    def update_condition(self) -> str:                 # 2. replace a row only if the event is newer
        return ("s.event_ts > t.event_ts OR "
                "(s.event_ts = t.event_ts AND s.event_id <> t.event_id AND s.kafka_offset > t.kafka_offset)")
```

1. **Dedupe before MERGE.** If two source rows match one target row, Delta raises an error. A redelivered message does exactly that, so each batch is reduced to the newest event per key first.
2. **Newer-wins condition.** An unconditional `whenMatchedUpdateAll()` lets a late AUTHORISED event overwrite a SETTLED one. Events for one transaction share a partition (keyed by account), so offset breaks event-time ties. A redelivery of the event already applied is a no-op.
3. **Insert-only MERGE for side tables.** Fraud alerts and dead letters use `whenNotMatchedInsert` keyed on `transaction_id` and on `(topic, partition, offset)`, so replays insert nothing. The alternative, `txnAppId`/`txnVersion` idempotent appends, silently drops new data when a checkpoint is reset, because batch ids restart at 0.
4. **Tables are created up front** (`tables.py`), not by a first-batch `mode("overwrite")`.

All four MERGE-written tables (Silver, fraud alerts, dead letters, CDC accounts) go through the same `IdempotentMergeSink.write`, and one shared test suite checks every one of them for both properties: a batch with repeated messages merges cleanly, and a replayed batch changes nothing.

### What the tests prove

| Scenario | Test | Result |
|---|---|---|
| Duplicates in one batch | `test_silver_merge.py` | one row, no MERGE error |
| Late event in a later batch | `test_older_event_cannot_overwrite_newer` | newer state kept |
| Same batch processed twice | `test_replaying_a_batch_changes_nothing` | all tables identical |
| Restart from checkpoint | `test_restart_from_checkpoint_reprocesses_nothing` | 0 rows read, tables identical |
| **Crash after MERGE, before checkpoint commit** (commit marker deleted) | `test_crash_between_merge_and_checkpoint_commit` | batch re-run, tables identical |
| Checkpoint lost, all offsets replayed | `test_fresh_checkpoint_replay_of_same_offsets` | tables identical |
| 1,200 chaotic messages | `test_final_state_matches_ground_truth` | Silver equals an independent Python computation |
| Same against real Kafka, with DLQ topic | `integration/test_kafka_e2e.py` | ground truth + DLQ topic + replay |
| Postgres INSERT / UPDATE / **DELETE** via Debezium | `integration/test_debezium_e2e.py` | delete captured, replay identical |

Gold is the exception: it is an append-only aggregation, so it is exactly-once through its checkpoint (the Delta sink records each batch id). Resetting the Gold checkpoint means rebuilding Gold, which is standard for append-mode aggregates.

---

## Log-based CDC with Debezium

A watermark extract (`WHERE updated_at > :last_run`) only sees rows that still exist, so **hard deletes are invisible** to it. Debezium reads the Postgres WAL, so a `DELETE` arrives as an event with `op = 'd'` and the full before-image (`REPLICA IDENTITY FULL`).

- Ordering uses the Postgres **LSN**, which is monotonic, so `s._source_lsn > t._source_lsn` decides whether a change applies.
- Deletes are **soft** (`_is_deleted = true`, keeping the LSN). That tombstone row stops a replayed older insert from bringing the account back (`test_deleted_row_is_not_resurrected_by_replayed_insert`). `active_accounts()` filters them out.
- Kafka tombstones (null values after a delete) are dropped. Unknown ops (such as truncate) go to the dead-letter table.

## Dead-letter handling

Invalid messages are never silently dropped. Validation is a chain of small rule classes (`src/streaming/validation.py`), and the first rule that fails supplies the reason: `malformed_json`, `missing_field:<name>`, `invalid_amount:*`, `invalid_event_time`, `unsupported_status` or `unsupported_op`. Each is written to two places:

- **`quarantine/dead_letter`** (Delta): keyed by source position, so exactly-once and queryable.
- **`sa.transactions.dlq`** (Kafka): payload plus an `error_reason` header, for replay tooling. It is at-least-once, so consumers dedupe on the source position in the payload.

JSON is parsed in `PERMISSIVE` mode with a `_corrupt_record` column. Otherwise Spark turns unparseable JSON into a row of nulls, indistinguishable from a sparse record.

## Gold aggregates

The original version of this job used `countDistinct` in a streaming aggregation, which Structured Streaming rejects at query start. Gold now uses:

- `approx_count_distinct(account_id)` (HyperLogLog++)
- a 2-minute watermark with **append** output: each window is written once, when final
- `dropDuplicatesWithinWatermark(["event_id"])` so producer retries don't inflate counts
- only `AUTHORISED` events, so a purchase is counted once, not once per lifecycle step
- grouping by currency: amounts aren't summed across currencies

## Monitoring

`BatchMetricsListener` is an Observer: it subscribes to Spark's streaming queries through `StreamingQueryListener`, and the queries never reference it. It logs every micro-batch as a `BatchMetrics` record: input rows, processing rate, trigger duration and Kafka consumer lag (`maxOffsetsBehindLatest`). It appends the same data to `_metrics/streaming_progress.jsonl` and warns when lag passes a threshold.

```text
[silver_transactions] batch=0 rows=500 duration=28938ms rate=17.3/s lag=0
[accounts_cdc] batch=0 rows=19 duration=20282ms rate=0.9/s lag=0
```

One detail the tests caught: calling `batch_df.isEmpty()` inside `foreachBatch` is an extra scan that Spark counts in `numInputRows`, which inflated the reported throughput. The writers don't use it.

---

## Code design

Each step of a micro-batch sits behind a small interface with interchangeable implementations. `job.py` wires them together. Nothing downstream knows which source, sink or rule set it was given.

```text
 StreamSource  (Strategy)                 KafkaSource · EventHubsSource · LandingFileSource
     │  Kafka-shaped rows: key, value, topic, partition, offset, timestamp
     ▼
 MicroBatchWriter  (Template Method)      TransactionBatchWriter · AccountsCdcBatchWriter
     │  parse ─▶ ValidationChain  (Chain of Responsibility) ─▶ error_reason
     ├─ invalid ─▶ DeadLetterSink         DeltaDeadLetterSink · KafkaDeadLetterSink · FanOutDeadLetterSink
     └─ valid ───▶ IdempotentMergeSink  (Template Method)
                     SilverTransactionsSink · FraudAlertSink · AccountsSink · DeltaDeadLetterSink

 BatchMetricsListener  (Observer) ◀── Spark notifies it after every micro-batch
```

| Pattern / principle | Where | Why it is there |
| --- | --- | --- |
| **Template Method** | [`IdempotentMergeSink`](src/streaming/merge.py) | `write()` fixes the algorithm: prepare → dedupe per key → project → `MERGE`. Subclasses fill in `key_columns`, `order_columns`, `target_schema` and `update_condition()`. Four tables share one MERGE implementation. A sink that doesn't override `update_condition()` is insert-only. |
| **Template Method** | [`MicroBatchWriter`](src/streaming/writers.py) | The `foreachBatch` steps (parse, dead-letter, write valid rows to each sink), plus caching, counts and logging, are written once. A stream supplies `parse()` and `valid_rows()`. |
| **Strategy** | [`StreamSource`](src/streaming/sources.py) | Kafka, Event Hubs and landing files all return the same columns, so the queries are written once. `EventHubsSource` is a `KafkaSource` with SASL options and the namespace's endpoint. The `SOURCES` registry in `job.py` maps `--source` names to builders, so a new source is one more entry (open/closed). |
| **Chain of Responsibility** | [`validation.py`](src/streaming/validation.py) | Each rule (`NotNull`, `WellFormedJson`, `RequiredField`, `Positive`, `OneOf`) is a small class. The first rule that fails supplies the dead-letter reason; a rule that passes defers to the next one. The chain compiles to a single `CASE WHEN` column, so it runs in the JVM with no Python UDF. `transaction_rules()` and `debezium_rules()` are the two chains. |
| **Observer** | [`BatchMetricsListener`](src/streaming/monitoring.py) | Spark is the subject. The listener subscribes with `addListener` and is notified on start, progress and termination. The queries hold no reference to it. |
| **Composite** | `FanOutDeadLetterSink` | Several dead-letter sinks behave as one, so the writers take a single sink. |
| **Dependency inversion** | `MicroBatchWriter`, `run()` | Writers depend on the `BatchSink`/`DeadLetterSink` protocols, and `run()` takes a `StreamSource`. Concrete classes are chosen at the edge (`main()`, the Databricks notebook) and injected. |
| **Value objects** | `LakePaths`, `KafkaSettings`, `BatchMetrics` | Frozen dataclasses: immutable, comparable and safe to share between threads (the listener runs on a py4j callback thread). |
| **Liskov substitution, tested** | [`tests/test_merge_sink_contract.py`](tests/test_merge_sink_contract.py) | One behavioural suite runs against every merge sink: repeated messages in a batch, and a replayed batch that must change nothing. A new sink that passes it can stand in for any other. |
| **Static typing** | `mypy --strict` in CI | Interfaces are checked, not just documented. |

**Adding a table**, for example chargebacks: subclass `IdempotentMergeSink`, set `key_columns` and, if needed, `order_columns` and `update_condition()`. Add it to a writer's `sinks` and to `CASES` in the contract test. The writer, the job and the other sinks need no changes.

**Adding a validation rule**: subclass `ValidationRule` and implement `failed()`, then put it in the chain at the point where its reason should take priority.

## Repository layout

```text
src/
  fraud_rules.py            weights and thresholds (single source of truth)
  producer/                 synthetic events, chaos injection, Kafka + Kafka-shaped file sinks
  streaming/
    sources.py              StreamSource strategies: Kafka, Event Hubs, landing files
    validation.py           validation rules as a Chain of Responsibility
    transforms.py           parse → validate → fraud features → dedupe (pure DataFrame functions)
    merge.py                IdempotentMergeSink: the keyed-MERGE Template Method
    writers.py              MicroBatchWriter: the foreachBatch Template Method
    sinks.py                Silver and fraud-alert sinks, the transactions writer
    dead_letter.py          dead-letter projection, Delta / Kafka / fan-out sinks
    cdc.py                  Debezium envelope parsing, LSN-ordered MERGE, soft deletes
    gold.py                 windowed aggregation
    monitoring.py           StreamingQueryListener
    tables.py · schemas.py · config.py · spark.py · job.py
  reference/pandas_reference.py   pure-Python rules: fast unit tests and a parity oracle for Spark
pipelines/databricks/       thin notebook wrapper: Event Hubs SASL, secret scope, ADLS paths
docker/                     compose (Kafka KRaft, Postgres 16, Debezium 2.7), init SQL, connector config
scripts/register_cdc_connector.py
tests/                      unit · Spark/Delta · streaming exactly-once · CDC · Gold · monitoring
tests/integration/          real Kafka, real Debezium
```

## CI

| Job | What runs |
|---|---|
| **Unit + Spark/Delta** | `mypy --strict`, then 115 tests on a local Spark 3.5 session with Delta 3.3, then the demo pipeline twice |
| **Integration** | Docker Compose stack (Kafka KRaft, Postgres, Debezium); producer → Kafka → Spark → Delta and Postgres → Debezium → Delta. Services that can't be reached **fail** the job rather than skip |

## Deploying on Databricks

`pipelines/databricks/transactions_streaming_job.py` imports the same `src/streaming` code from a Databricks Git folder. It points the Kafka source at the Azure Event Hubs Kafka endpoint (SASL_SSL) and reads the connection string from a **secret scope**, not a widget. Tables live on ADLS Gen2. Use DBR 14.3 LTS or later (Spark 3.5, Delta 3).

## Background

This is a public reconstruction of the streaming ELT pattern I worked on at Mercedes-Benz South Africa: Event Hubs → Databricks Structured Streaming → Delta `MERGE`, replacing a batch ADF → PostgreSQL upsert flow. In that production system the change reduced the pipeline's share of cloud cost from about 80% to 30–40%. This repo contains no employer code or data. Everything here is synthetic and written from scratch.

## Tech stack

| | |
|---|---|
| Streaming | Spark Structured Streaming 3.5.7 (`foreachBatch`, watermarks, `availableNow`) |
| Storage | Delta Lake 3.3 (`MERGE`, change data feed on Silver, `DESCRIBE HISTORY`) |
| Messaging | Apache Kafka 3.9 in KRaft mode (no ZooKeeper) · Azure Event Hubs (Kafka endpoint) |
| CDC | Debezium 2.7 Postgres connector (pgoutput) · PostgreSQL 16 |
| Testing | pytest: 115 unit/Spark tests + 2 end-to-end integration tests, 89% coverage · mypy --strict |
| CI | GitHub Actions (Spark job, compose-based integration job) |
