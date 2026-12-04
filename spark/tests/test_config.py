import pytest

from stream.config import ConfigError, load_config

ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "kafka:19092",
    "KAFKA_TOPIC": "prices.raw",
    "STARTING_OFFSETS": "earliest",
    "TRIGGER_SECONDS": "30",
    "CHECKPOINT_DIR": "/opt/spark/checkpoints/prices",
    "POSTGRES_HOST": "timescaledb",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "crypto",
    "POSTGRES_USER": "crypto",
    "POSTGRES_PASSWORD": "secret",
    "HEARTBEAT_FILE": "/tmp/spark-heartbeat",
    "LOG_LEVEL": "info",
}


@pytest.fixture
def env(monkeypatch):
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    return monkeypatch


def test_loads_all_values(env):
    cfg = load_config()
    assert cfg.trigger_seconds == 30
    assert cfg.postgres_port == 5432
    assert cfg.log_level == "INFO"


def test_password_not_in_repr(env):
    assert "secret" not in repr(load_config())


@pytest.mark.parametrize("name", list(ENV))
def test_missing_variable_fails(env, name):
    env.delenv(name)
    with pytest.raises(ConfigError, match=name):
        load_config()


def test_invalid_starting_offsets(env):
    env.setenv("STARTING_OFFSETS", "middle")
    with pytest.raises(ConfigError, match="STARTING_OFFSETS"):
        load_config()


def test_trigger_must_be_positive(env):
    env.setenv("TRIGGER_SECONDS", "0")
    with pytest.raises(ConfigError, match="TRIGGER_SECONDS"):
        load_config()
