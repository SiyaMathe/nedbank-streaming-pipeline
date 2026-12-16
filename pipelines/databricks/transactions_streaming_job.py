# Databricks notebook source
# MAGIC %md
# MAGIC ## SA transactions: Structured Streaming job (Databricks deployment)
# MAGIC
# MAGIC A thin wrapper. All logic lives in `src/streaming` and is the code the
# MAGIC test suite runs, locally and in CI. This notebook only supplies the
# MAGIC Databricks pieces: the Event Hubs Kafka endpoint, SASL auth from a secret
# MAGIC scope, and ADLS Gen2 paths.
# MAGIC
# MAGIC Run from a Databricks Git folder (Repos) so `src` is importable, as a
# MAGIC Job task on a cluster with DBR 14.3 LTS or later (Spark 3.5, Delta 3).

# COMMAND ----------

dbutils.widgets.text("eventhubs_namespace", "my-namespace")
dbutils.widgets.text("transactions_topic", "sa.transactions.raw")
dbutils.widgets.text("dlq_topic", "sa.transactions.dlq")
dbutils.widgets.text("lake_root", "abfss://streaming@mystorage.dfs.core.windows.net/sa_transactions")
dbutils.widgets.text("secret_scope", "streaming")
dbutils.widgets.text("trigger_interval", "10 seconds")

NAMESPACE = dbutils.widgets.get("eventhubs_namespace")
LAKE_ROOT = dbutils.widgets.get("lake_root")
TRIGGER = {"processingTime": dbutils.widgets.get("trigger_interval")}

# The connection string comes from a secret scope, never a widget: widget
# values are visible in the job's run history.
EH_CONN = dbutils.secrets.get(dbutils.widgets.get("secret_scope"), "eventhubs-connection-string")

# COMMAND ----------

from src.streaming.config import LakePaths
from src.streaming.dead_letter import DeltaDeadLetterSink, FanOutDeadLetterSink, KafkaDeadLetterSink
from src.streaming.job import start_transaction_queries
from src.streaming.monitoring import BatchMetricsListener
from src.streaming.sources import EventHubsSource, event_hubs_kafka_options
from src.streaming.tables import ensure_tables

source = EventHubsSource(
    NAMESPACE,
    dbutils.widgets.get("transactions_topic"),
    EH_CONN,
    starting_offsets="earliest",  # only used the first time; afterwards the checkpoint decides
)
paths = LakePaths(LAKE_ROOT)

# COMMAND ----------

ensure_tables(spark, paths)
spark.streams.addListener(BatchMetricsListener())  # progress + lag in the driver log

raw = source.read(spark)

# The DLQ goes to an Event Hub too: the same Kafka sink, with the same SASL options.
dlq = FanOutDeadLetterSink(
    DeltaDeadLetterSink(paths.dead_letter),
    KafkaDeadLetterSink(
        EventHubsSource.bootstrap_for(NAMESPACE),
        dbutils.widgets.get("dlq_topic"),
        options=event_hubs_kafka_options(EH_CONN),
    ),
)
queries = start_transaction_queries(raw, paths, dlq, trigger=TRIGGER)

# COMMAND ----------

for q in spark.streams.active:
    print(f"{q.name}: {q.status['message']}")

spark.streams.awaitAnyTermination()
