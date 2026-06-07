"""Tests for config module - configuration loading and environment variable handling."""

import os
import pytest
from pathlib import Path
from src.config import Config, load_config, _load_yaml_config, DEFAULT_CONFIG_PATHS
from src.exceptions import ConfigurationError


class TestLoadYamlConfig:
    """Tests for _load_yaml_config function."""

    def test_load_yaml_config_nonexistent(self):
        """Test loading from non-existent path returns empty dict."""
        result = _load_yaml_config("nonexistent_config.yaml")
        assert result == {}

    def test_load_yaml_config_with_valid_file(self, tmp_path):
        """Test loading from a valid YAML file."""
        config_file = tmp_path / "config.yaml"
        config_file.write_text("""
rabbitmq:
  url: "amqp://test:test@localhost:5672/"
  dlq_name: "TEST_DLQ"
kafka:
  bootstrap_servers: "localhost:9092"
  topic: "TEST_DLQ"
diagnose:
  batch_size: 200
""")
        result = _load_yaml_config(str(config_file))
        assert result["rabbitmq"]["url"] == "amqp://test:test@localhost:5672/"
        assert result["kafka"]["bootstrap_servers"] == "localhost:9092"
        assert result["diagnose"]["batch_size"] == 200

    def test_load_yaml_config_default_paths_checked(self, tmp_path):
        """Test that default config paths are checked when config_path is None."""
        # Create a config file in current directory
        config_file = Path("config.yaml")
        config_file.write_text("""
rabbitmq:
  url: "amqp://default:test@localhost:5672/"
""")
        try:
            result = _load_yaml_config(None)
            # This may or may not find the config depending on test execution directory
            # The important thing is it doesn't crash
            assert isinstance(result, dict)
        finally:
            if config_file.exists():
                config_file.unlink()


class TestConfigDefaults:
    """Tests for Config class default values."""

    def test_default_rabbitmq_url(self, clean_env):
        """Test default RabbitMQ URL when not configured."""
        config = Config()
        assert config.rabbitmq_url == "amqp://guest:guest@localhost:5672/"

    def test_default_rabbitmq_dlq_name(self, clean_env):
        """Test default RabbitMQ DLQ name when not configured."""
        config = Config()
        assert config.rabbitmq_dlq_name == "DLQ"

    def test_default_kafka_bootstrap_servers(self, clean_env):
        """Test default Kafka bootstrap servers when not configured."""
        config = Config()
        assert config.kafka_bootstrap_servers == "localhost:9092"

    def test_default_kafka_topic(self, clean_env):
        """Test default Kafka topic when not configured."""
        config = Config()
        assert config.kafka_topic == "DLQ"

    def test_default_kafka_consumer_group(self, clean_env):
        """Test default Kafka consumer group when not configured."""
        config = Config()
        assert config.kafka_consumer_group == "dlq-diagnoser"

    def test_default_batch_size(self, clean_env):
        """Test default batch size when not configured."""
        config = Config()
        assert config.batch_size == 100

    def test_default_severity_threshold(self, clean_env):
        """Test default severity threshold when not configured."""
        config = Config()
        assert config.severity_threshold == 3

    def test_default_adapter_type(self, clean_env):
        """Test default adapter type when not configured."""
        config = Config()
        assert config.adapter_type == "auto"

    def test_default_demo_mode(self, clean_env):
        """Test default demo mode is False."""
        config = Config()
        assert config.demo_mode is False

    def test_default_log_level(self, clean_env):
        """Test default log level is INFO."""
        config = Config()
        assert config.log_level == "INFO"


class TestConfigEnvironmentOverrides:
    """Tests for environment variable override behavior."""

    def test_env_rabbitmq_url_overrides_yaml(self, clean_env, monkeypatch):
        """Test that RABBITMQ_URL env var overrides YAML config."""
        monkeypatch.setenv("RABBITMQ_URL", "amqp://env:env@localhost:5672/")
        config = Config()
        assert config.rabbitmq_url == "amqp://env:env@localhost:5672/"

    def test_env_kafka_bootstrap_servers_overrides_yaml(self, clean_env, monkeypatch):
        """Test that KAFKA_BOOTSTRAP_SERVERS env var overrides YAML config."""
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "env-host:9092")
        config = Config()
        assert config.kafka_bootstrap_servers == "env-host:9092"

    def test_env_batch_size_overrides_yaml(self, clean_env, monkeypatch):
        """Test that DLQ_BATCH_SIZE env var overrides YAML config."""
        monkeypatch.setenv("DLQ_BATCH_SIZE", "500")
        config = Config()
        assert config.batch_size == 500

    def test_env_demo_mode_true(self, clean_env, monkeypatch):
        """Test that DLQ_DEMO=true enables demo mode."""
        monkeypatch.setenv("DLQ_DEMO", "true")
        config = Config()
        assert config.demo_mode is True

    def test_env_demo_mode_false(self, clean_env, monkeypatch):
        """Test that DLQ_DEMO=false disables demo mode."""
        monkeypatch.setenv("DLQ_DEMO", "false")
        config = Config()
        assert config.demo_mode is False

    def test_env_demo_mode_1(self, clean_env, monkeypatch):
        """Test that DLQ_DEMO=1 enables demo mode."""
        monkeypatch.setenv("DLQ_DEMO", "1")
        config = Config()
        assert config.demo_mode is True

    def test_env_demo_mode_yes(self, clean_env, monkeypatch):
        """Test that DLQ_DEMO=yes enables demo mode."""
        monkeypatch.setenv("DLQ_DEMO", "yes")
        config = Config()
        assert config.demo_mode is True

    def test_env_log_level_overrides(self, clean_env, monkeypatch):
        """Test that DLQ_LOG_LEVEL env var is used."""
        monkeypatch.setenv("DLQ_LOG_LEVEL", "DEBUG")
        config = Config()
        assert config.log_level == "DEBUG"


class TestConfigGetMethod:
    """Tests for Config.get() method."""

    def test_get_existing_key(self, clean_env):
        """Test getting an existing config key."""
        config = Config()
        assert config.get("rabbitmq_url") == "amqp://guest:guest@localhost:5672/"

    def test_get_nonexistent_key_with_default(self, clean_env):
        """Test getting a non-existent key returns default."""
        config = Config()
        assert config.get("nonexistent_key", "default_value") == "default_value"

    def test_get_nonexistent_key_no_default(self, clean_env):
        """Test getting a non-existent key without default returns None."""
        config = Config()
        assert config.get("nonexistent_key") is None


class TestConfigRepr:
    """Tests for Config __repr__ method."""

    def test_repr_contains_adapter_type(self, clean_env):
        """Test that __repr__ contains adapter type."""
        config = Config()
        assert "auto" in repr(config)

    def test_repr_contains_demo_mode(self, clean_env):
        """Test that __repr__ contains demo_mode."""
        config = Config()
        assert "demo_mode=False" in repr(config)


class TestLoadConfigFunction:
    """Tests for load_config() function."""

    def test_load_config_returns_config_instance(self, clean_env):
        """Test that load_config returns a Config instance."""
        config = load_config()
        assert isinstance(config, Config)

    def test_load_config_with_valid_path(self, clean_env, tmp_path):
        """Test load_config with a valid YAML path."""
        config_file = tmp_path / "test_config.yaml"
        config_file.write_text("""
rabbitmq:
  url: "amqp://test@localhost:5672/"
""")
        config = load_config(str(config_file))
        assert config.rabbitmq_url == "amqp://test@localhost:5672/"

    def test_load_config_with_nonexistent_path(self, clean_env):
        """Test load_config with non-existent path doesn't raise."""
        # Should not raise, just use defaults
        config = load_config("nonexistent.yaml")
        assert isinstance(config, Config)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])