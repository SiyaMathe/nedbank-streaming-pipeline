"""Stream source strategies. Option-building needs no Spark session or broker."""

import pytest

from src.streaming.config import KafkaSettings
from src.streaming.sources import (
    SPARK_PLAIN_LOGIN,
    EventHubsSource,
    KafkaSource,
    LandingFileSource,
    StreamSource,
    event_hubs_kafka_options,
)


def test_kafka_options():
    opts = KafkaSource("broker:9092", "t", starting_offsets="latest", max_offsets_per_trigger=5).options()
    assert opts == {
        "kafka.bootstrap.servers": "broker:9092",
        "subscribe": "t",
        "startingOffsets": "latest",
        "maxOffsetsPerTrigger": "5",
        "failOnDataLoss": "true",
    }


def test_extra_options_cannot_override_the_safety_settings():
    opts = KafkaSource("b:9092", "t", extra_options={"failOnDataLoss": "false", "kafka.x": "1"}).options()
    assert opts["failOnDataLoss"] == "true"
    assert opts["kafka.x"] == "1"


def test_from_settings_reads_offsets_and_rate_limit():
    settings = KafkaSettings(bootstrap_servers="b:1", starting_offsets="latest", max_offsets_per_trigger=7)
    src = KafkaSource.from_settings(settings, "topic")
    assert (src.bootstrap_servers, src.topic, src.starting_offsets, src.max_offsets_per_trigger) == (
        "b:1", "topic", "latest", 7,
    )


def test_every_source_is_a_stream_source():
    assert isinstance(KafkaSource("b", "t"), StreamSource)
    assert isinstance(LandingFileSource("x"), StreamSource)


@pytest.mark.spark
def test_landing_source_reads_kafka_shaped_records(spark, tmp_path):
    from src.producer.transaction_producer import EventGenerator, write_kafka_shaped_files

    write_kafka_shaped_files(EventGenerator(seed=3).messages(10), str(tmp_path), records_per_file=10)
    df = LandingFileSource(str(tmp_path)).read(spark)
    assert df.isStreaming
    assert df.columns == ["key", "value", "topic", "partition", "offset", "timestamp"]


def test_event_hubs_source_points_at_the_kafka_endpoint_with_sasl():
    src = EventHubsSource("my-ns", "sa.transactions.raw", "Endpoint=sb://my-ns/;SharedAccessKey=secret")
    opts = src.options()
    assert opts["kafka.bootstrap.servers"] == "my-ns.servicebus.windows.net:9093"
    assert opts["kafka.security.protocol"] == "SASL_SSL"
    assert opts["kafka.sasl.mechanism"] == "PLAIN"
    assert 'username="$ConnectionString"' in opts["kafka.sasl.jaas.config"]
    assert opts["kafka.sasl.jaas.config"].startswith("kafkashaded.")
    assert opts["subscribe"] == "sa.transactions.raw"


def test_event_hubs_secret_stays_out_of_repr():
    src = EventHubsSource("my-ns", "t", "SharedAccessKey=secret")
    assert "secret" not in repr(src)


def test_open_source_spark_uses_the_unshaded_login_module():
    opts = event_hubs_kafka_options("cs", login_module=SPARK_PLAIN_LOGIN)
    assert opts["kafka.sasl.jaas.config"].startswith("org.apache.kafka.")


def test_job_builds_each_named_source():
    from src.streaming.job import SOURCES

    settings = KafkaSettings(bootstrap_servers="b:1", transactions_topic="txns")
    kafka = SOURCES["kafka"](settings, "landing")
    files = SOURCES["files"](settings, "landing")
    assert isinstance(kafka, KafkaSource) and kafka.topic == "txns"
    assert isinstance(files, LandingFileSource) and files.path == "landing"


def test_kafka_sources_also_dead_letter_to_a_topic_with_the_same_auth():
    from src.streaming.config import LakePaths
    from src.streaming.dead_letter import DeltaDeadLetterSink, FanOutDeadLetterSink, KafkaDeadLetterSink
    from src.streaming.job import dead_letter_sink_for

    paths = LakePaths("lake")
    assert isinstance(dead_letter_sink_for(LandingFileSource("x"), paths, "dlq"), DeltaDeadLetterSink)

    eh = EventHubsSource("ns", "t", "conn")
    sink = dead_letter_sink_for(eh, paths, "dlq")
    assert isinstance(sink, FanOutDeadLetterSink)
    topic_sink = sink.sinks[1]
    assert isinstance(topic_sink, KafkaDeadLetterSink)
    assert topic_sink.bootstrap_servers == "ns.servicebus.windows.net:9093"
    assert topic_sink.options["kafka.security.protocol"] == "SASL_SSL"
