"""Stream source strategies. Option-building needs no Spark session or broker."""

import pytest

from src.streaming.config import KafkaSettings
from src.streaming.sources import KafkaSource, LandingFileSource, StreamSource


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
