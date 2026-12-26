{#
  Turns a Bronze change-event log into one current row per key (Silver).

  * Bronze rows are Debezium events after DebeziumTransform: the row's columns plus "_cdc"
    (op I/U/D, ts = change time), the Kafka partition and offset, and _ingest_ts.
  * The newest event per key wins: by change time, then Kafka partition and offset.
  * Incremental runs read only events ingested since the last run (minus a 10-minute look-back for
    late arrivals) and rank them together with the rows already in Silver. A late or re-sent old
    event therefore never overwrites a newer state, and running the model twice changes nothing:
    the merge is idempotent (DDIA ch. 8, pp. 430-431).
  * A delete becomes is_deleted = true (a soft delete; Gold filters it out).
#}
{% macro silver_dedup(source_table, key_cols, columns) %}
{%- set cols = columns | join(', ') -%}
with incoming as (
    select
        {{ cols }},
        upper("_cdc"."op") = 'D'          as is_deleted,
        "_cdc"."ts"                       as changed_at,
        _kafka_metadata_partition         as kafka_partition,
        _kafka_metadata_offset            as kafka_offset,
        _ingest_ts                        as ingested_at
    from {{ source('bronze', source_table) }}
    {% if is_incremental() %}
    where _ingest_ts > (
        select coalesce(max(ingested_at), timestamp '1970-01-01 00:00:00 UTC') from {{ this }}
    ) - interval '10' minute
    {% endif %}
),
{% if is_incremental() %}
current_rows as (
    select {{ cols }}, is_deleted, changed_at, kafka_partition, kafka_offset, ingested_at
    from {{ this }} as t
    where exists (
        select 1 from incoming as i
        where {% for k in key_cols %}i.{{ k }} = t.{{ k }}{% if not loop.last %} and {% endif %}{% endfor %}
    )
),
unioned as (
    select * from incoming
    union all
    select * from current_rows
),
{% else %}
unioned as (
    select * from incoming
),
{% endif %}
ranked as (
    select *,
           row_number() over (
               partition by {{ key_cols | join(', ') }}
               order by changed_at desc, kafka_partition desc, kafka_offset desc
           ) as rn
    from unioned
)
select {{ cols }}, is_deleted, changed_at, kafka_partition, kafka_offset, ingested_at
from ranked
where rn = 1
{% endmacro %}
