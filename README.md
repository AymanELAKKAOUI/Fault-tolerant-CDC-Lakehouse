# CSC5355 Final Project: a CDC lakehouse on one laptop

Every change committed in a PostgreSQL shop database flows through Debezium and Kafka into Apache Iceberg
tables on a 3-node MinIO cluster, is cleaned into Bronze, Silver and Gold layers by dbt on Trino, and is
scheduled and watched by Airflow. Every stateful layer runs on three nodes so that the replication,
failover and partitioning chapters of *Designing Data-Intensive Applications* (2nd ed.) can be tested by
breaking things on purpose (section 6).

All commands are for **PowerShell on Windows** with Docker Desktop, run from the project folder.

**Contents**
1. [Architecture](#1-architecture)
2. [Before the first start (once)](#2-before-the-first-start-once)
3. [Bring the platform up, one profile at a time](#3-bring-the-platform-up-one-profile-at-a-time)
4. [Stop, start again, reset](#4-stop-start-again-reset)
5. [Tests](#5-tests)
6. [Experiments E1 to E12](#6-experiments-e1-to-e12)
7. [Troubleshooting](#7-troubleshooting)

---

## 1. Architecture

```
 generator\shop_generator.py      ddia\writer.py (probes)
              \                     /
               v                   v
   PostgreSQL 17   pg1 (primary) --WAL--> pg2, pg3 (standbys)   quorum commit: ANY 1 (pg1, pg2, pg3)
               |  logical decoding (pgoutput), failover slot "debezium_shop"
               v
   Kafka Connect   connect1, connect2  (one group: tasks move between workers)
     Debezium source "shop-cdc"  --------->  Kafka 4.1 KRaft  kafka1..3   RF 3, min ISR 2
     Iceberg sink "lakehouse-sink" <-------  topics shop.public.*         (exactly-once, commit every 60 s)
               |
               v
   Lakekeeper REST catalog  <---->  MinIO  minio1..3 (6 drives, erasure coded, SSE)  behind nginx "minio-lb"
               ^                       bucket "lakehouse": bronze / silver / gold Iceberg tables (Parquet, zstd)
               |
   Trino 476   coordinator + 2 workers  <---  dbt (Silver merge, Gold star schema, analytics views)
               ^
   Airflow 3   cdc_ingestion_guard (5 min), medallion_build (15 min), lakehouse_maintenance (daily)
```

| Profile  | Services (containers are named `csc5355-<service>-1`) | Ports on the laptop |
|----------|--------------------------------------------------------|---------------------|
| `lake`   | minio1-3, minio-lb (nginx), meta-db, lakekeeper; one-shot: minio-bucket, minio-versioning, minio-encryption, lakekeeper-migrate, catalog-bootstrap | S3 9000 (minio-lb), nodes 9011-9013, Lakekeeper 8181 |
| `source` | pg1, pg2, pg3; one-shot: pg-setup | 15432, 15433, 15434 (host side) |
| `stream` | kafka1-3, connect1, connect2; one-shot: kafka-init | Kafka 9092, 9094, 9096; Connect 8083, 8084 |
| `query`  | trino-coordinator, trino-worker1, trino-worker2; one-shot: trino-init | Trino 8080 |
| `orch`   | airflow-apiserver, airflow-scheduler, airflow-dag-processor, airflow-triggerer; one-shot: airflow-init | Airflow 8090 |

```
csc5355-project/
  docker-compose.yml   .env.example   requirements.txt   pytest.ini
  postgres/     postgresql.conf, pg_hba.conf, pg-node-entrypoint.sh (primary or standby), init/, setup.sh
  kafka/        topics.sh (every topic created explicitly, RF 3)
  connect/      Dockerfile, build-iceberg-sink.ps1/.sh, shop-cdc.json, lakehouse-sink.json, register.ps1
  minio/        nginx.conf (load balancer in front of the 3 nodes)
  catalog/      meta-db-init.sql, bootstrap.sh (Lakekeeper bootstrap + warehouse)
  trino/        coordinator/ and worker/ configs, catalog/lakehouse.properties
  dbt/lakehouse dbt project: models/silver, models/gold, models/analytics, tests, analyses
  airflow/      Dockerfile (Airflow + dbt-trino), dags/
  generator/    common.py, load_retail.py (real history), shop_generator.py (generated activity)
  ddia/         platform_monitor.py (T1), writer.py (T2), reconcile.py, plot_timeline.py, lost_update.py,
                pg_failover.ps1, pg_rebuild.ps1, trino_queries.sql, logs/
  tests/        unit/ (no containers), integration/ (platform running)
  data/retail/  online_retail_II.csv (you download it; not submitted)
```

---

## 2. Before the first start (once)

### 2.1 Requirements

* Docker Desktop with the WSL 2 backend. In `%UserProfile%\.wslconfig` set:
  ```
  [wsl2]
  memory=12GB
  swap=8GB
  ```
  then run `wsl --shutdown` and start Docker Desktop again. Check: `docker info --format "{{.MemTotal}}"` prints about 12.5 billion.
* Python 3.11 or newer (`py --version`), about 25 GB of free disk.
* Nothing else: Java, Git, dbt and the Kafka tools all run inside containers.

The full platform needs about 11.5 GB. Every container has a `mem_limit`. If the laptop struggles, stop the
`orch` profile during the failure experiments that don't need Airflow (`docker compose stop airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer`).

### 2.2 Put the folder somewhere simple

Unzip the project **outside OneDrive** (for example `C:\dev\csc5355-project`): OneDrive locks and
"online-only" placeholders break Docker bind mounts. Then, in PowerShell:

```powershell
cd C:\dev\csc5355-project
Get-ChildItem -Recurse | Unblock-File                     # files from a zip are marked as downloaded
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned       # once, so that the .ps1 scripts can run
```

### 2.3 Free the ports

The ports in the table above must be free. List what is running and stop other projects (stopping keeps their data):

```powershell
docker ps --format "table {{.Names}}\t{{.Ports}}"
docker stop <container> ...
```

Never use `docker system prune` or `docker volume prune`: they delete other projects' data too.

### 2.4 Create `.env`

```powershell
Copy-Item .env.example .env
"lakehouse-key:" + [Convert]::ToBase64String([byte[]](1..32 | ForEach-Object { Get-Random -Maximum 256 }))   # -> MINIO_KMS_SECRET_KEY
py -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"                          # -> AIRFLOW_FERNET_KEY
notepad .env
```

Paste the two generated values, and change every `ChangeMe...` password (letters and digits only: some
passwords end up inside URLs). **Never submit `.env`.** For the report, quote the image tags in `.env`.
Chainguard's MinIO images only publish `:latest`: after the first pull, pin the digest that
`docker images --digests cgr.dev/chainguard/minio` shows.

### 2.5 Python tools on Windows

The loader, the generator, the experiment scripts and the tests run on Windows:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r requirements.txt
py -m pytest tests\unit                  # 46 passed, 1 skipped (the DAG test runs inside Airflow, section 5)
```

### 2.6 Download the Online Retail II dataset

*Online Retail II* (UCI Machine Learning Repository, dataset 502, licence CC BY 4.0): the invoice lines of a UK
online gift retailer, 1 Dec 2009 to 9 Dec 2011, about 1.07 million rows. Download the CSV from Kaggle
(`mashlyn/online-retail-ii-uci`) and save it as `data\retail\online_retail_II.csv`. Columns used: Invoice,
StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country. (From the UCI `.xlsx` instead: save
both sheets into one CSV with the same header.) The cleaning rules are in `generator\load_retail.py`.

### 2.7 A prompt for the demo video

The video must show the date, the time, the machine name and the prompts. Add this to your profile
(`notepad $PROFILE`, create the file if asked), then open a new PowerShell window:

```powershell
function prompt { "[{0:yyyy-MM-dd HH:mm:ss}] $env:USERNAME@$env:COMPUTERNAME $(Split-Path -Leaf (Get-Location))> " -f (Get-Date) }
```

### 2.8 Build the Iceberg sink connector (about 10-20 minutes, once)

Iceberg publishes no ready-made Kafka Connect zip, so this builds it from the `apache-iceberg-1.11.0`
source tag inside a JDK container:

```powershell
.\connect\build-iceberg-sink.ps1
Get-ChildItem connect\plugins\iceberg-sink\lib | Measure-Object     # a few hundred jar files
```

---

## 3. Bring the platform up, one profile at a time

Compose reads the active profiles from `COMPOSE_PROFILES`. Each step **adds** one profile, so every later
`docker compose` command sees all the services started so far. In every new terminal, run the first two lines
of the "every terminal" box with the profiles you have reached.

```powershell
# every terminal
cd C:\dev\csc5355-project ; .\.venv\Scripts\Activate.ps1
$env:COMPOSE_PROFILES = "lake,source,stream,query,orch"     # once everything is up
```

Two helpers used below (paste them into the terminal, or into `$PROFILE`). They send the SQL on standard input,
which avoids PowerShell's quoting problems with native commands:

```powershell
function pgq($node, $sql) { $sql | docker exec -i "csc5355-$node-1" psql -U postgres -d shop }
function trq($sql) { ($sql.TrimEnd().TrimEnd(';') + ';') | docker exec -i csc5355-trino-coordinator-1 trino --catalog lakehouse --output-format ALIGNED }
```

### Step 1. Object storage and catalog (`lake`)

```powershell
$env:COMPOSE_PROFILES = "lake"
docker compose up -d
docker compose ps -a          # one-shot jobs: "Exited (0)"; the rest "running (healthy)"
```

Check:
* `docker compose run --rm --no-deps minio-bucket admin info local` shows 3 servers, 6 drives online, and the
  erasure-code parity (quote it in the report: it sets how many drives can fail, E8).
* `docker compose run --rm --no-deps minio-bucket encrypt info local/lakehouse` shows SSE-S3.
* `docker compose logs catalog-bootstrap` ends with the warehouse created (or "already exists" on later runs).
* http://localhost:8181/ui lists the `lakehouse` warehouse.

### Step 2. Source database (`source`)

```powershell
$env:COMPOSE_PROFILES = "lake,source"
docker compose up -d
docker compose logs pg-setup          # pg_stat_replication: pg2 and pg3 streaming, sync_state "quorum"
```

pg1 initialises the database; pg2 and pg3 find the primary, clone it with `pg_basebackup` and stream from it.
Check:
* `pgq pg1 "select application_name, state, sync_state from pg_stat_replication"` lists pg2 and pg3, `streaming`, `quorum`.
* `pgq pg2 "select pg_is_in_recovery()"` returns `t`.
* `pgq pg1 "show synchronous_standby_names"` returns `ANY 1 (pg1, pg2, pg3)`.

### Step 3. Load the data, before CDC starts

Loading first means the rows reach Bronze through Debezium's initial snapshot, at full speed.

```powershell
py generator\load_retail.py                         # ~44k invoices, ~800k order lines, about a minute
py generator\shop_generator.py --mode backfill      # page views for the history: ~1M more rows
pgq pg1 "select (select count(*) from customers) customers, (select count(*) from orders) orders, (select count(*) from order_items) items, (select count(*) from page_views) views"
```

For a quick trial run use `py generator\load_retail.py --limit-orders 2000` instead. To reload, add `--force`.

### Step 4. Kafka and Kafka Connect (`stream`)

```powershell
$env:COMPOSE_PROFILES = "lake,source,stream"
docker compose build                 # the Connect image: Debezium + the Iceberg sink you built
docker compose up -d
docker compose logs kafka-init       # every topic created
```

Check:
* `docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 --describe --topic shop.public.orders`:
  leaders spread over brokers 1, 2, 3; `Isr` lists all three.
* `docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka1:29092 describe --status`: one Raft leader, two followers.
* `curl.exe -s localhost:8083/connector-plugins` lists `PostgresConnector` and `IcebergSinkConnector`.

### Step 5. Register the CDC source

```powershell
.\connect\register.ps1 -SourceOnly       # connector and task RUNNING, on connect1 or connect2
```

Check:
* `pgq pg1 "select slot_name, slot_type, active, failover from pg_replication_slots"`: `debezium_shop` is logical, active, `failover = t`.
* `pgq pg2 "select slot_name, synced from pg_replication_slots"`: the slot exists on the standby with `synced = t`.
* `docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka1:29092 --topic shop.public.orders`:
  the end offsets add up to the number of orders (the snapshot).
* One event: `docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka1:29092 --topic shop.public.orders --from-beginning --max-messages 1`
  shows `schema` and `payload` with `before`, `after`, `op` and `source.lsn`.

### Step 6. Query engine (`query`)

```powershell
$env:COMPOSE_PROFILES = "lake,source,stream,query"
docker compose up -d
docker compose logs trino-init           # schemas bronze, silver, gold created
trq "select node_id, coordinator, state from system.runtime.nodes"     # 3 active nodes
```

The Trino UI at http://localhost:8080 (any user name) shows 2 active workers.

### Step 7. Register the Iceberg sink

The sink writes into the `bronze` namespace that `trino-init` just created.

```powershell
.\connect\register.ps1 -SinkOnly         # connector + 3 tasks RUNNING
```

After one commit interval (60 s):
* `trq "show tables from bronze"` lists customers, order_items, orders, page_views, products.
* one snapshot per commit interval:
  ```powershell
  trq 'select committed_at, summary[''added-data-files''] files, summary[''added-records''] records from bronze."orders$snapshots" order by committed_at desc limit 5'
  ```
* `py ddia\reconcile.py`: for each table, the Kafka count equals the Bronze count and `dup_offsets` is 0.
* `docker compose run --rm --no-deps minio-bucket ls --recursive local/lakehouse | Select-Object -First 20` shows the Parquet and metadata files.

More checks in `ddia\trino_queries.sql`.

### Step 8. Orchestration (`orch`)

```powershell
$env:COMPOSE_PROFILES = "lake,source,stream,query,orch"
docker compose build                     # the Airflow image with dbt-trino
docker compose up -d
```

Open http://localhost:8090 and sign in as `admin` with `AIRFLOW_ADMIN_PASSWORD`. The three DAGs start unpaused:

| DAG | Schedule | What it does |
|-----|----------|--------------|
| `cdc_ingestion_guard` | every 5 min | checks both connectors on either worker, restarts failed ones, fails if Bronze is older than 2 commit intervals + 60 s |
| `medallion_build` | every 15 min, one run at a time | `dbt source freshness`, then Silver, then Gold + analytics (retries 2) |
| `lakehouse_maintenance` | daily | `optimize`, `expire_snapshots`, `remove_orphan_files` (7 days) on every table |

Run the first build now instead of waiting 15 minutes:

```powershell
docker compose exec airflow-scheduler airflow dags trigger medallion_build
```

The first run builds Silver from the whole snapshot, so it takes a few minutes. Then:

```powershell
trq "select count(*) from silver.silver_orders where not is_deleted"
trq "select * from gold.v_revenue_by_period"
```

`cdc_ingestion_guard` turns red while nothing writes to the source (Bronze stops getting new snapshots): that is
the freshness check doing its job. Start the generator (step 9) and it turns green.

Lineage graph for the report (optional):

```powershell
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt/lakehouse && $DBT_BIN docs generate --profiles-dir . --target-path target'
py -m http.server 8085 -d dbt\lakehouse\target          # open http://localhost:8085
```

### Step 9. Live activity

```powershell
py generator\shop_generator.py --mode stream --rate 20
```

New orders from real Online Retail II customers, status updates, deletes of abandoned orders, price changes and page views.
It prints a line of counts every few seconds and reconnects by itself after a failover.

---

## 4. Stop, start again, reset

```powershell
$env:COMPOSE_PROFILES = "lake,source,stream,query,orch"
docker compose stop          # stop everything, keep the data
docker compose up -d         # start again; the one-shot jobs re-run harmlessly (they are idempotent)
docker compose down          # remove the containers, keep the volumes
docker compose down -v       # FULL RESET: also deletes this project's volumes (csc5355_*), then go back to section 3
```

`down -v` only touches volumes named `csc5355_*`. The Iceberg build cache (`iceberg-build`) is kept; remove it
with `docker volume rm iceberg-build` once you no longer need to rebuild the sink.

After the experiments, put the defaults back:

```powershell
pgq <primary> "alter system set synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'" ; pgq <primary> "select pg_reload_conf()"
.\connect\register.ps1                 # both connectors back to the JSON files (key columns, commit interval)
```

After E4 the primary is no longer pg1 (it is whichever node `pg_failover.ps1` promoted). Find it with
`foreach ($n in "pg1","pg2","pg3") { "$n " + (docker exec "csc5355-$n-1" psql -U postgres -d shop -tAc "select pg_is_in_recovery()") }`
(`f` = primary). `register.ps1` points Debezium at the current primary by itself, and the writers find it through
`target_session_attrs=read-write`, so there is no need to move the primary back. A stopped stack keeps its roles:
`docker compose stop` / `up -d` brings back the same primary and standbys.

### Quick start after the first install

```powershell
cd C:\dev\csc5355-project; .\.venv\Scripts\Activate.ps1; $env:COMPOSE_PROFILES = "lake,source,stream,query,orch"
docker compose up -d                                   # 2-5 minutes until every container is healthy
docker compose ps --format "table {{.Name}}\t{{.Status}}"
curl.exe -s localhost:8083/connectors?expand=status    # shop-cdc and lakehouse-sink RUNNING
docker compose exec airflow-scheduler airflow dags unpause medallion_build
docker compose exec airflow-scheduler airflow dags unpause cdc_ingestion_guard
docker compose exec airflow-scheduler airflow dags unpause lakehouse_maintenance
py generator\shop_generator.py --mode stream --rate 5 --seed ([DateTimeOffset]::Now.ToUnixTimeSeconds())   # fresh seed every time
```

---

## 5. Tests

| Kind | Command | Needs |
|------|---------|-------|
| Unit: generator and loader | `py -m pytest tests\unit` | nothing running |
| Unit: configuration (RF 3, min ISR 2, failover slot, memory limits, healthchecks...) | same | nothing running |
| Unit: DAGs import, expected tasks | `docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests/test_dags.py -q` | `orch` up |
| dbt: schema tests, data tests, unit test of the Silver de-duplication | run by `medallion_build`; by hand: `docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt/lakehouse && $DBT_BIN build --profiles-dir . --target-path /tmp/t --log-path /tmp/l'` | `query` up |
| Integration IT1-IT5 | `py -m pytest -m integration tests\integration -v` | everything up, both connectors registered |

Integration tests: IT1 inserts reach Bronze; IT2 an update and a delete reach Silver; IT3 a new column flows
through without a restart; IT4 order totals in Postgres equal Gold (**stop the generator first**); IT5 no Kafka
record is written twice to Bronze. IT2 and IT4 trigger `medallion_build` and wait for it (a few minutes each).
Run one with `-k it5`.

---

## 6. Experiments E1 to E12

Each experiment breaks or varies one thing and compares the result with the book. Page numbers are PDF pages of
the 2nd-edition early release (Kleppmann and Riccomini).

### The routine

Open four PowerShell windows (the "every terminal" box from section 3 in each):

| Window | Runs |
|--------|------|
| **T1** monitor | `py ddia\platform_monitor.py` : every second, role and lag of each Postgres node, Kafka leader and ISR, Connect tasks, MinIO quorum, Bronze freshness |
| **T2** writer | `py ddia\writer.py` (retry mode) or `py ddia\writer.py --mode raw` (one attempt, 5 s deadline: every failure is visible). Ctrl+C prints the committed/failed counts, latency percentiles and the longest gap |
| **T3** you | the `docker compose kill / stop / start`, `docker network disconnect` commands |
| **T4** load | `py generator\shop_generator.py --mode stream --rate 20` when the experiment wants load |

Before: `Remove-Item ddia\logs\*.csv`, start T1, T2 (and T4), wait until T1 shows every layer healthy with no lag.
After: bring every node back, wait for one `medallion_build` run, then

```powershell
py ddia\reconcile.py                                              # lost? duplicated? (per table)
py ddia\plot_timeline.py --last 15 --title "E4: primary failover" --out ddia\logs\e4.png
```

`plot_timeline.py` draws write latency, the role of every node and Bronze freshness on one time axis, and prints
the numbers for the results table (latency and freshness percentiles, longest write gap).

Notes on names: containers are `csc5355-<service>-1`; `docker compose kill/stop/start <service>` use the
service name. The primary is whichever node T1 shows as `primary`: after E4 it is no longer pg1.

### E1. Healthy baseline (ch. 2 pp. 59-68, ch. 6 p. 258)

Run T2 (`py ddia\writer.py --interval 1`) and T4 for 10 minutes, break nothing. Record: standby replay lag,
Kafka ISR = 3, commit latency p50/p95/p99, freshness p50/p95/p99 (from `plot_timeline.py`).
Expect freshness close to one commit interval (the sink batches), and a p99 well above the p50.

### E2. Asynchronous, quorum and fully synchronous commit (ch. 6 pp. 261-263)

With pg1 as primary, 3 minutes per mode, T2 in raw mode:

```powershell
pgq pg1 "alter system set synchronous_standby_names = ''" ; pgq pg1 "select pg_reload_conf()"                         # asynchronous
pgq pg1 "alter system set synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'" ; pgq pg1 "select pg_reload_conf()"   # quorum (default)
pgq pg1 "alter system set synchronous_standby_names = 'FIRST 2 (pg2, pg3)'" ; pgq pg1 "select pg_reload_conf()"      # both synchronous
```

In the quorum and the FIRST 2 modes, `docker compose stop pg3` for a minute, then `docker compose start pg3`.
Expect: commits continue under ANY 1, and hang (T2 shows FAIL after 5 s) under FIRST 2 until pg3 returns.
Put ANY 1 back at the end.

### E3. Standby failure and catch-up (ch. 6 p. 267), priority 2

```powershell
docker compose stop pg3          # 3 minutes under load
pgq pg1 "select slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) retained from pg_replication_slots"
docker compose start pg3
```

Expect: pg3 disappears from `pg_stat_replication`, its slot keeps WAL (`retained` grows), and after the restart the
replay lag in T1 falls back to 0. A standby that stays away fills the disk up to `max_slot_wal_keep_size` (2 GB).

### E4. Primary failover with CDC running, then split brain (ch. 6 pp. 268-270)

```powershell
docker compose kill pg1            # T3, with T2 (retry mode) and T4 running
.\ddia\pg_failover.ps1             # picks the standby with the most replayed WAL, promotes it, creates slots,
                                   # restores quorum commit, repoints Debezium; prints a timestamp for every step
```

The writers find the new primary by themselves (their connection string lists pg1, pg2, pg3 with
`target_session_attrs=read-write`), and so does the remaining standby. Debezium resumes from the failover slot that
PostgreSQL synced to the standbys. Measure the write downtime (longest gap in T2's summary): it includes your
reaction time, because failover here is manual.

Then `py ddia\reconcile.py`: nothing lost, possibly a few re-sent events (`resent` column) that Silver absorbs.

**Split brain.** Start the old primary as it is: `docker compose start pg1`. It comes back still believing it is
the primary. Start a second writer in a new window, `py ddia\writer.py --mode raw`: new connections try pg1 first,
and pg1 accepts them. Its commits hang and fail after 5 s, because no standby follows pg1 any more and quorum
commit never gets its acknowledgement: a partial fence. Postgres still warns that "the transaction has already
committed locally", so those rows exist on pg1 only. Remove the protection to see a full split brain:

```powershell
pgq pg1 "alter system set synchronous_standby_names = ''" ; pgq pg1 "select pg_reload_conf()"
```

Now both pg1 and the new primary accept writes. Compare `pgq pg1 "select count(*) from page_views where page = '__probe'"`
with the same query on the new primary: the two copies have diverged, and rows written to pg1 never reach Bronze
(Debezium reads the new primary). Fence the old primary by rebuilding it as a standby of the real one:

```powershell
docker compose stop pg1
.\ddia\pg_rebuild.ps1 -Node pg1    # wipes pg1's volume, clones the current primary, streams from it
```

Optional variant: repeat with `"slot.failover": "false"` in `connect\shop-cdc.json` (re-register after a full
reset). The slot does not exist on the promoted node, so the connector fails after failover.

### E5. Kafka broker failures (ch. 6 p. 261, ch. 7 p. 356)

```powershell
docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 --describe --topic shop.public.orders
docker compose kill kafka2        # the leader of partition 0 (T1 shows it); wait 2 minutes
docker compose kill kafka3        # a second broker; wait 1 minute
docker compose start kafka2 kafka3
```

Expect: with one broker down, leadership moves to a follower in seconds, the ISR shrinks to 2 and CDC continues.
With two down, the ISR (1) is below `min.insync.replicas` (2): Debezium's `acks=all` writes are refused, and
the KRaft quorum also lost its majority (1 of 3 voters). Postgres keeps the WAL: the `slot` lag in T1 grows.
After the restart: ISR back to 3, CDC catches up, `reconcile.py` shows nothing lost.

### E6. Network partition instead of a crash (ch. 6 pp. 268-270; optional ch. 9 pp. 443-450)

Disconnect, wait 60-90 s, reconnect **with the service name as alias** (otherwise the others cannot resolve it):

```powershell
docker network disconnect lakehouse csc5355-kafka2-1
docker network connect --alias kafka2 lakehouse csc5355-kafka2-1

docker network disconnect lakehouse csc5355-connect1-1          # the worker that runs the sink tasks (T1: "on ...")
docker network connect --alias connect1 lakehouse csc5355-connect1-1

docker network disconnect lakehouse csc5355-pg3-1
docker network connect --alias pg3 lakehouse csc5355-pg3-1
```

Expect: a killed process is noticed at once (connection refused), a partitioned one only when a timeout expires,
so detection is slower than in E5. The sink tasks move to connect2; IT5 (`py -m pytest -m integration tests\integration -k it5`)
shows the cut-off worker did not also commit. pg3 falls behind and catches up, while quorum commit carries on.

### E7. A Connect worker dies during a commit: exactly-once (ch. 8 pp. 427, 430-431)

```powershell
docker compose logs -f --since 1m connect1 connect2 | Select-String -Pattern "commit"
docker compose kill connect1       # in the seconds around a commit; then docker compose start connect1
```

Repeat three times at different points of the 60 s cycle. Expect: tasks move to the other worker, commits
resume; IT5 finds no Kafka offset twice in Bronze (Kafka to Iceberg is exactly-once: one Kafka transaction
holds the data files and the offsets). If the Debezium task moved too, `reconcile.py` may show `resent` events
(Postgres to Kafka is at-least-once), and Silver still equals Postgres: the idempotent merge closes the gap.

### E8. MinIO node failures (ch. 2 p. 71, ch. 6 p. 266)

```powershell
docker compose stop minio3                                              # 3 minutes under load
docker compose run --rm --no-deps minio-bucket admin info local         # 4 of 6 drives online
docker compose stop minio2                                              # below quorum
docker compose start minio2 minio3
docker compose run --rm --no-deps minio-bucket admin info local         # all drives back; healing runs in the background
```

Expect: one node down, sink commits and Trino queries continue through `minio-lb`. Two down, commits fail and the
sink retries; nothing is lost because Kafka still holds the records (`reconcile.py` after the restart).
Compare the erasure-coding overhead (parity from step 1) with three full copies.

### E9. Partitioning, hot keys, rebalancing, pruning (ch. 7 pp. 341-356)

```powershell
$k = "docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka1:29092 --topic shop.public.orders"
Invoke-Expression $k                                                     # before
py generator\shop_generator.py --mode stream --rate 20 --hot-customer 0.3 --duration 300
Invoke-Expression $k                                                     # after: growth per partition is even (key = order_id)
```

Re-key orders by customer, run the same load again, count again (one partition now gets 30% more):

```powershell
$cfg = Invoke-RestMethod http://localhost:8083/connectors/shop-cdc/config
$cfg | Add-Member -NotePropertyName "message.key.columns" -NotePropertyValue "public.orders:customer_id" -Force
Invoke-RestMethod -Method Put -Uri http://localhost:8083/connectors/shop-cdc/config -ContentType application/json -Body ($cfg | ConvertTo-Json)
# ... load + count ..., then put the original key back:
.\connect\register.ps1 -SourceOnly
```

Add partitions (cannot be undone): `docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 --alter --topic shop.public.orders --partitions 6`.
With the generator running, orders updated after the change land in a different partition than their earlier events:

```powershell
trq "select count(*) from (select order_id from bronze.orders group by order_id having count(distinct _kafka_metadata_partition) > 1)"
```

Pruning: run the two `EXPLAIN ANALYZE` queries of `ddia\trino_queries.sql` (E9) and compare input rows, bytes and splits.

### E10. Snapshot isolation and lost updates (ch. 8 pp. 385-398)

Readers, while `medallion_build` rebuilds Gold (`docker compose exec airflow-scheduler airflow dags trigger medallion_build`):

```powershell
1..60 | ForEach-Object { trq "select count(*), sum(revenue_cents) from gold.agg_daily_sales" ; Start-Sleep 2 }
```

Every answer is either the old totals or the new ones, never a mix. Then time travel with the E10 queries in
`ddia\trino_queries.sql` (`FOR VERSION AS OF` the previous snapshot returns the old totals exactly).

Writers, two Silver merges at once (bypassing Airflow's one-run-at-a-time rule):

```powershell
foreach ($i in 1, 2) { docker compose exec -d airflow-scheduler bash -c "cd /opt/airflow/dbt/lakehouse && `$DBT_BIN run --select silver_orders --profiles-dir . --target-path /tmp/t$i --log-path /tmp/l$i > /tmp/run$i.log 2>&1" }
Start-Sleep 90 ; foreach ($i in 1, 2) { docker compose exec airflow-scheduler tail -n 5 /tmp/run$i.log }
```

Expect one of the two commits to fail with an Iceberg commit conflict (optimistic concurrency), if the runs overlapped.

Source side, lost updates in Postgres:

```powershell
py ddia\lost_update.py --method naive            # READ COMMITTED read-then-write: updates lost
py ddia\lost_update.py --method atomic           # UPDATE ... SET stock = stock - 1: none lost
py ddia\lost_update.py --method for_update       # SELECT ... FOR UPDATE: none lost
py ddia\lost_update.py --method repeatable_read  # serialization errors, retried: none lost
```

### E11. Encoding and schema evolution (ch. 4 p. 184, ch. 5 pp. 217-234), priority 2

Size of one event with and without the embedded schema:

```powershell
$m = docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka1:29092 --topic shop.public.orders --partition 0 --offset 100 --max-messages 1 2>$null
"with schema: {0} bytes, payload only: {1} bytes" -f $m.Length, (($m | ConvertFrom-Json).payload | ConvertTo-Json -Compress -Depth 10).Length
```

Bytes for the same rows: `pgq <primary> "select pg_size_pretty(pg_total_relation_size('orders'))"`; Kafka:
`docker exec csc5355-kafka1-1 /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server kafka1:29092 --describe --topic-list shop.public.orders`
(divide by 3 replicas); Bronze: the E11 query in `ddia\trino_queries.sql`.

Schema changes: a compatible one is IT3 (`-k it3`, adds `coupon_code`). An incompatible one on a scratch column:

```powershell
pgq <primary> "alter table orders add column e11_note integer"
pgq <primary> "update orders set e11_note = 1 where order_id in (select order_id from orders limit 5)"
# wait one commit interval: Bronze gains e11_note as an integer column
pgq <primary> "alter table orders alter column e11_note type text"
pgq <primary> "update orders set e11_note = 'x' where order_id in (select order_id from orders limit 5)"
```

Expect the sink task to fail on the next commit (an Iceberg column cannot change from int to string). Recover:
`trq "alter table bronze.orders drop column e11_note"`, restart the task
(`Invoke-RestMethod -Method Post "http://localhost:8083/connectors/lakehouse-sink/restart?includeTasks=true&onlyFailed=true"`),
then `pgq <primary> "alter table orders drop column e11_note"`.

### E12. Commit interval: freshness against file count (ch. 2 p. 62, ch. 4 p. 184), priority 2

For 10 s, 60 s and 300 s, 10 minutes of the same load each:

```powershell
$cfg = Invoke-RestMethod http://localhost:8083/connectors/lakehouse-sink/config
$cfg.'iceberg.control.commit.interval-ms' = "10000"
Invoke-RestMethod -Method Put -Uri http://localhost:8083/connectors/lakehouse-sink/config -ContentType application/json -Body ($cfg | ConvertTo-Json)
```

Record freshness p50/p95 (`plot_timeline.py`), files and snapshots per minute (E12 query in `trino_queries.sql`),
and a Bronze query time before and after `optimize`. `cdc_ingestion_guard` fails at 300 s (its limit is built for
60 s): expected. Put the default back with `.\connect\register.ps1 -SinkOnly`.

### Results table

One row per experiment: what failed, writes blocked (s), freshness impact, events lost, duplicates in Bronze /
Silver, book prediction confirmed. It is filled from `reconcile.py` and the `plot_timeline.py` output; the measured
table and one paragraph per experiment are in the report (section 4.4). Summary of our run: no committed write was
lost in any experiment and Bronze never held a duplicate Kafka offset; writes stopped only when the design says they
must (FIRST 2 with a standby down: 52 s; failover: 35 s; primary cut off by a partition: 88 s); E4 reproduced split
brain when the old primary returned unfenced. After all twelve, `reconcile.py` matched every table (Kafka = Bronze,
Silver = Postgres).

---

## 7. Troubleshooting

| Symptom | Cause and fix |
|---------|---------------|
| `error during connect ... docker_engine` | Docker Desktop is not running. Start it, wait for "Engine running". |
| `port is already allocated` | Another project holds the port (section 2.3). |
| `set ... in .env` when starting | A variable in `.env` is empty; `MINIO_KMS_SECRET_KEY` and `AIRFLOW_FERNET_KEY` must be generated (2.4). |
| `/bin/bash^M` or `bash\r: not found` | A `.sh` file was saved with Windows line endings. Re-extract it, or save it as LF in your editor. |
| pg2 / pg3 restart, "waiting for a primary" | pg1 is not healthy yet, or its password changed after the first start. `docker compose logs pg1`. |
| Connect: `IcebergSinkConnector` not in `connector-plugins` | Build the sink (2.8) before `docker compose build`; rebuild with `docker compose build --no-cache connect1`. |
| Sink task FAILED, "namespace does not exist" | Register the sink only after `trino-init` ran (step 6 before step 7), then restart the task. |
| Sink task FAILED after an outage | Check `curl.exe -s localhost:8083/connectors/lakehouse-sink/status`, then restart: `Invoke-RestMethod -Method Post "http://localhost:8083/connectors/lakehouse-sink/restart?includeTasks=true&onlyFailed=true"` (the guard DAG does this every 5 min). |
| Trino fails on `fs.native-s3.enabled` | From Trino 481 the property is `fs.s3.enabled`: rename it in both `lakehouse.properties` files. |
| `cdc_ingestion_guard` red | No writes reach the source (start the generator), or the sink is down. |
| Airflow DAG missing | `docker compose logs airflow-dag-processor` shows the import error. |
| Everything slow, containers restarting | `docker stats --no-stream`; stop `orch` during experiments; run one Trino worker. |
| Want a clean slate | Section 4: `docker compose down -v`, then section 3 again (keep the built sink). |
| Kafka offsets stop growing after a failover or a re-registration | Debezium points at a standby. Run `.\connect\register.ps1 -SourceOnly` (it looks up the current primary); the replication slot kept the WAL, nothing is lost. |
| Sink FAILED with `NullPointerException ... "value" is null` after changing the message key | The new key lacks a field that Bronze's `_cdc.key` struct marks as required. Make the key fields optional (Iceberg schema update through the Lakekeeper REST API), then restart the failed tasks. |
| Sink FAILED with `NumberFormatException` after an `ALTER COLUMN ... TYPE` in Postgres | Incompatible type change (E11). Drop the column in Bronze (`alter table bronze.<t> drop column <c>` in Trino) and restart the tasks; the sink re-creates it with the new type. |
| Builds pile up as queued runs, Silver far behind Bronze | `medallion_build` was left paused (`airflow dags list`), or each build takes longer than 15 min because RAM is short. Unpause it; stop other programs. |
| Trino queries fail with `Remote end closed connection` | The coordinator stalled and restarted (RAM pressure). Wait until `docker compose ps trino-coordinator` is healthy and rerun. |
| IT2 / IT4 time out although the data is right | Under load the sink's commits slip and builds queue up. Run them with the generator stopped and no build queued; check the rows by hand. |
| C: runs out of space | Docker's disk and WSL swap live on C:. Keep 5 GB free; `watchdog.ps1`-style checks help. Never delete the live `swap.vhdx` while WSL runs; quitting Docker Desktop frees it. |
#   F a u l t - t o l e r a n t - C D C - L a k e h o u s e  
 