"""Configuration tests: the settings the design depends on are really in the files."""
import json
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
SERVICES = COMPOSE["services"]
ONE_SHOT = {s for s, c in SERVICES.items() if c.get("restart") == "no"}
LONG_RUNNING = set(SERVICES) - ONE_SHOT


def test_three_nodes_per_stateful_layer():
    for prefix in ("pg", "kafka", "minio", "connect"):
        nodes = [s for s in SERVICES if s.startswith(prefix) and s[len(prefix):].isdigit()]
        assert len(nodes) >= (2 if prefix == "connect" else 3), prefix


@pytest.mark.parametrize("service", sorted(LONG_RUNNING))
def test_every_long_running_service_has_a_memory_limit(service):
    assert "mem_limit" in SERVICES[service], service


@pytest.mark.parametrize("service", ["pg1", "pg2", "pg3", "kafka1", "kafka2", "kafka3", "connect1", "connect2",
                                     "minio-lb", "meta-db", "lakekeeper", "trino-coordinator"])
def test_stateful_services_have_healthchecks(service):
    assert "healthcheck" in SERVICES[service]


def test_kafka_durability_settings():
    env = SERVICES["kafka1"]["environment"]
    assert int(env["KAFKA_DEFAULT_REPLICATION_FACTOR"]) == 3
    assert int(env["KAFKA_MIN_INSYNC_REPLICAS"]) == 2
    assert env["KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE"] == "false"
    assert int(env["KAFKA_TRANSACTION_STATE_LOG_MIN_ISR"]) == 2


def test_topics_are_created_with_rf3_and_min_isr2():
    script = (ROOT / "kafka" / "topics.sh").read_text()
    assert "--replication-factor 3" in script and "min.insync.replicas=2" in script


def test_debezium_source_settings():
    cfg = json.loads((ROOT / "connect" / "shop-cdc.json").read_text())
    assert cfg["slot.failover"] == "true"
    assert cfg["producer.override.acks"] == "all"
    assert cfg["producer.override.enable.idempotence"] == "true"
    assert cfg["time.precision.mode"] == "connect"
    assert cfg["tombstones.on.delete"] == "false"


def test_iceberg_sink_settings():
    cfg = json.loads((ROOT / "connect" / "lakehouse-sink.json").read_text())
    assert cfg["transforms"].split(",") == ["dbz", "kafkameta", "ingest"]
    assert "iceberg.control.commit.interval-ms" in cfg
    assert cfg["iceberg.tables.default-partition-by"] == "day(_ingest_ts)"
    assert cfg["iceberg.tables.auto-create-props.write.parquet.compression-codec"] == "zstd"
    assert "iceberg.tables.cdc-field" not in cfg     # Bronze is append-only


def test_postgres_replication_settings():
    conf = (ROOT / "postgres" / "postgresql.conf").read_text()
    for line in ("wal_level = logical", "sync_replication_slots = on", "hot_standby_feedback = on"):
        assert line in conf
