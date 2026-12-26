# Fault-Tolerant CDC Lakehouse

A fault-tolerant data platform that captures changes from a PostgreSQL database and streams them into Apache Iceberg tables. It transforms raw data into analytical datasets while ensuring data consistency and reliability during system failures.

The platform runs locally using Docker Compose and was tested through 12 failure experiments inspired by *Designing Data-Intensive Applications (2nd Edition)*.

**Key Results:** No committed database write was lost, and no Kafka record was duplicated in Bronze during the experiments.


## Architecture

**Data Flow:**  
Order Generator → PostgreSQL → Debezium → Kafka → Bronze → Silver → Gold

Airflow schedules data transformations using dbt and Trino.

The Bronze, Silver, and Gold layers are stored as Apache Iceberg tables on a three-node MinIO cluster, with Lakekeeper managing the Iceberg catalog.

- **Bronze:** Stores incoming change events.
- **Silver:** Contains cleaned and deduplicated data representing the current state.
- **Gold:** Provides analytical tables, a star schema, and sales aggregates.

## Technologies

| Layer | Technology |
|---|---|
| Source Database | PostgreSQL 17 |
| Change Data Capture | Debezium, Kafka Connect |
| Streaming | Apache Kafka 4.1 |
| Storage | MinIO |
| Table Format | Apache Iceberg |
| Catalog | Lakekeeper |
| Query Engine | Trino 476 |
| Data Transformation | dbt |
| Orchestration | Apache Airflow 3 |
| Environment | Docker Compose, Python 3.11+ |

## Fault Tolerance and Results

The platform was tested through 12 experiments involving database, Kafka, storage, and application failures.

| Experiment | Result |
|---|---|
| Primary database failure | Writes resumed after 35.5 seconds with manual failover. No data lost. |
| Two Kafka brokers stopped | Database continued accepting writes. Pipeline recovered. |
| Kafka Connect worker failures | No duplicate records in Bronze. |
| Two MinIO nodes stopped | Sink commits paused and recovered. |
| Database network partition | Writes stopped temporarily. No data lost. |
| Old primary restarted | Split-brain scenario reproduced and resolved by rebuilding the node. |
| Concurrent stock updates | 197 of 400 updates lost without protection; none lost with atomic updates or locking. |

### Performance

- Median write latency: 41 ms.
- Median Bronze ingestion delay: 44 seconds.
- Iceberg commit interval: 60 seconds.

## Requirements

- Windows with Docker Desktop and WSL 2.
- 12 GB of memory allocated to WSL.
- Python 3.11 or newer.
- Approximately 25 GB of free disk space.

## Getting Started

The project runs locally using Docker Compose. The complete installation and execution instructions are available in `RUNBOOK.md`.

### Setup Steps

1. Create the `.env` configuration file and update the required passwords and keys.
2. Create a Python virtual environment and install dependencies.
3. Download the Online Retail II dataset.
4. Build the Apache Iceberg sink.
5. Start PostgreSQL and MinIO, then load the dataset.
6. Start Kafka and Trino, then register the CDC pipeline.
7. Start Airflow and the live order generator.

**Available Services:**

| Service | Address |
|---|---|
| Airflow | http://localhost:8090 |
| Trino | http://localhost:8080 |
| Lakekeeper | http://localhost:8181/ui |

## Airflow Workflows

| DAG | Schedule | Purpose |
|---|---|---|
| `cdc_ingestion_guard` | Every 5 minutes | Monitors connectors and data freshness. |
| `medallion_build` | Every 15 minutes | Builds and tests Silver and Gold tables. |
| `lakehouse_maintenance` | Daily | Compacts files and removes old snapshots. |

## Testing

The project includes unit tests, integration tests, and a reconciliation script.

- Unit tests: `py -m pytest tests\unit`
- Integration tests: `py -m pytest -m integration tests\integration -v`
- Data reconciliation: `py ddia\reconcile.py`

The reconciliation script compares record counts across PostgreSQL, Kafka, Bronze, and Silver.

**Known Limitation:** The update and delete integration test (IT2) timed out under load on the local machine. The affected records were manually checked and found to be correct.

## Project Structure

- `airflow/` - Airflow configuration and DAGs.
- `catalog/` - Lakekeeper configuration.
- `connect/` - Debezium and Iceberg sink configuration.
- `dbt/lakehouse/` - Silver, Gold, and analytical models.
- `ddia/` - Failover, monitoring, and reconciliation scripts.
- `generator/` - Dataset loader and order generator.
- `kafka/` - Kafka topic configuration.
- `minio/` - Storage and load balancer configuration.
- `postgres/` - Database replication configuration.
- `tests/` - Unit and integration tests.
- `trino/` - Query engine configuration.

## Limitations

- All nodes run on a single laptop. The experiments test individual node failures, not complete machine failure.
- Database failover is initiated manually using `ddia\pg_failover.ps1`.

## Author

**Ayman ELAKKAOUI**

## Credits

- **Dataset:** Online Retail II, UCI Machine Learning Repository (CC BY 4.0).
- **Reference Book:** *Designing Data-Intensive Applications, 2nd Edition* by Martin Kleppmann and Chris Riccomini.
