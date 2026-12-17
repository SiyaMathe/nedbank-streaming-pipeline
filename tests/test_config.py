from src.streaming.config import KafkaSettings, LakePaths


def test_settings_read_the_environment_at_construction(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.internal:29092")
    monkeypatch.setenv("MAX_OFFSETS_PER_TRIGGER", "250")
    s = KafkaSettings()
    assert s.bootstrap_servers == "kafka.internal:29092"
    assert s.max_offsets_per_trigger == 250


def test_settings_defaults(monkeypatch):
    for name in ("KAFKA_BOOTSTRAP_SERVERS", "TRANSACTIONS_TOPIC", "MAX_OFFSETS_PER_TRIGGER", "STARTING_OFFSETS"):
        monkeypatch.delenv(name, raising=False)
    s = KafkaSettings()
    assert (s.bootstrap_servers, s.transactions_topic, s.max_offsets_per_trigger, s.starting_offsets) == (
        "localhost:9092", "sa.transactions.raw", 10_000, "earliest",
    )


def test_explicit_values_win_over_the_environment(monkeypatch):
    monkeypatch.setenv("TRANSACTIONS_TOPIC", "from-env")
    assert KafkaSettings(transactions_topic="explicit").transactions_topic == "explicit"


def test_lake_paths_share_one_root():
    paths = LakePaths("abfss://lake@acct.dfs.core.windows.net/sa")
    assert paths.silver_transactions == "abfss://lake@acct.dfs.core.windows.net/sa/silver/transactions"
    assert paths.checkpoint("gold_summary_1m").endswith("/_checkpoints/gold_summary_1m")
