-- Iceberg time travel: today's daily sales against the same table as it was at var('as_of') (UTC).
--   dbt compile --select gold_time_travel --vars "{as_of: '2026-12-03 09:00:00'}"
-- then run target/compiled/lakehouse/analyses/gold_time_travel.sql in Trino.
-- The Gold tables use on_table_exists=replace, so earlier snapshots survive each rebuild.
with now_state as (
    select count(*) as row_count, sum(revenue_cents) / 100.0 as revenue
    from {{ ref('agg_daily_sales') }}
),
past_state as (
    select count(*) as row_count, sum(revenue_cents) / 100.0 as revenue
    from {{ ref('agg_daily_sales') }} for timestamp as of timestamp '{{ var("as_of") }} UTC'
)
select 'now' as version, * from now_state
union all
select 'as of {{ var("as_of") }}', * from past_state
