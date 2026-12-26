"""Shared helpers for the host-side Python tools (loader, generator, ddia scripts, tests).

Connection settings come from the project's .env file, so nothing is hard-coded twice.
The Postgres DSN lists all three nodes with target_session_attrs=read-write: libpq connects to
whichever node is currently the primary, which is what lets the writers survive a failover (E4).
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PG_PORTS = {15432: "pg1", 15433: "pg2", 15434: "pg3"}  # host ports (5432-5434 are often taken by a local Postgres)


def load_env(path: Path = ROOT / ".env") -> dict[str, str]:
    """Read KEY=VALUE lines from .env (ignores comments); real environment variables win."""
    values: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip()
    values.update({k: v for k, v in os.environ.items() if k in values or k.startswith(("PG", "TRINO"))})
    return values


def pg_dsn(read_write: bool = True, connect_timeout: int = 3) -> str:
    env = load_env()
    password = env.get("POSTGRES_PASSWORD", "")
    hosts = ",".join("localhost" for _ in PG_PORTS)
    ports = ",".join(str(p) for p in PG_PORTS)
    attrs = "read-write" if read_write else "any"
    return (f"host={hosts} port={ports} dbname=shop user=postgres password={password} "
            f"target_session_attrs={attrs} connect_timeout={connect_timeout}")


def pg_node_dsn(port: int, connect_timeout: int = 1) -> str:
    env = load_env()
    return (f"host=localhost port={port} dbname=shop user=postgres "
            f"password={env.get('POSTGRES_PASSWORD', '')} connect_timeout={connect_timeout}")


def node_of(conn) -> str:
    """Name of the Postgres node a psycopg connection ended up on."""
    try:
        return PG_PORTS.get(int(conn.info.port), str(conn.info.port))
    except Exception:  # noqa: BLE001
        return "?"


def trino_connection(schema: str = "bronze"):
    import trino  # imported lazily so unit tests run without it

    env = load_env()
    return trino.dbapi.connect(host=env.get("TRINO_HOST", "localhost"),
                               port=int(env.get("TRINO_PORT", "8080")),
                               user="tools", catalog="lakehouse", schema=schema)


KAFKA_BOOTSTRAP = "localhost:9092,localhost:9094,localhost:9096"
CONNECT_URLS = ["http://localhost:8083", "http://localhost:8084"]
MINIO_NODES = {"minio1": "http://localhost:9011", "minio2": "http://localhost:9012",
               "minio3": "http://localhost:9013"}
MINIO_LB = "http://localhost:9000"
