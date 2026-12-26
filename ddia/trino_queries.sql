-- Queries for the checks and experiments. Run them in the Trino CLI:
--   docker exec -it csc5355-trino-coordinator-1 trino --catalog lakehouse
-- (containers are named csc5355-<service>-1; "docker compose exec trino-coordinator trino" works too)
-- (or in DBeaver / any SQL client on localhost:8080, catalog "lakehouse").

-- ---------------------------------------------------------------- Phase 6 checks: the sink
SELECT committed_at, operation, summary['added-data-files'] AS files, summary['added-records'] AS records
FROM lakehouse.bronze."page_views$snapshots" ORDER BY committed_at DESC LIMIT 10;

SELECT count(*) AS files, round(avg(file_size_in_bytes) / 1e6, 2) AS avg_mb, sum(record_count) AS records
FROM lakehouse.bronze."page_views$files";

DESCRIBE lakehouse.bronze.orders;                       -- columns + "_cdc" + _kafka_metadata_* + _ingest_ts
SELECT * FROM lakehouse.bronze."orders$partitions";     -- one partition per ingestion day

-- One order's full history in Bronze (event log), then its current state in Silver
SELECT "_cdc".op, "_cdc".ts, status, _kafka_metadata_partition, _kafka_metadata_offset
FROM lakehouse.bronze.orders WHERE order_id = '<an order id>' ORDER BY "_cdc".ts;
SELECT * FROM lakehouse.silver.silver_orders WHERE order_id = '<an order id>';

-- ---------------------------------------------------------------- E9: partition pruning
-- Compare "Input" rows/bytes and the number of splits between the two plans.
EXPLAIN ANALYZE SELECT sum(price_cents) FROM lakehouse.gold.fact_order_lines
WHERE order_date = current_date - INTERVAL '3' DAY;
EXPLAIN ANALYZE SELECT sum(price_cents) FROM lakehouse.gold.fact_order_lines;

-- ---------------------------------------------------------------- E10: snapshot isolation and time travel
SELECT snapshot_id, committed_at, operation FROM lakehouse.gold."agg_daily_sales$snapshots" ORDER BY committed_at DESC;
SELECT sum(revenue_cents) FROM lakehouse.gold.agg_daily_sales;                                   -- now
SELECT sum(revenue_cents) FROM lakehouse.gold.agg_daily_sales FOR VERSION AS OF <snapshot_id>;   -- an older snapshot
SELECT sum(revenue_cents) FROM lakehouse.gold.agg_daily_sales
FOR TIMESTAMP AS OF current_timestamp - INTERVAL '1' HOUR;

-- ---------------------------------------------------------------- analytics over periods
SELECT * FROM lakehouse.gold.v_revenue_by_period ORDER BY period;
SELECT * FROM lakehouse.gold.v_week_over_week_by_state WHERE week >= current_date - INTERVAL '35' DAY ORDER BY state, week;
SELECT * FROM lakehouse.gold.v_month_to_date_by_category ORDER BY this_month_to_date DESC LIMIT 10;
SELECT * FROM lakehouse.gold.agg_daily_funnel ORDER BY visit_date DESC LIMIT 14;

-- ---------------------------------------------------------------- E11: storage size of the same rows
SELECT round(sum(file_size_in_bytes) / 1e6, 1) AS parquet_mb, sum(record_count) AS events
FROM lakehouse.bronze."orders$files";
-- compare with: SELECT pg_size_pretty(pg_total_relation_size('orders'));  (in psql)

-- ---------------------------------------------------------------- E12: files written per commit interval
SELECT date_trunc('minute', committed_at) AS minute, count(*) AS commits,
       sum(cast(summary['added-data-files'] AS integer)) AS files
FROM lakehouse.bronze."page_views$snapshots" GROUP BY 1 ORDER BY 1 DESC LIMIT 30;
ALTER TABLE lakehouse.bronze.page_views EXECUTE optimize(file_size_threshold => '64MB');
