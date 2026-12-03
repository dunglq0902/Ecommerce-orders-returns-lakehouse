-- Rank only delivery identities. Keeping payload_json in the ranking state
-- exceeds bounded Trino memory at enterprise scale. In table staging mode this
-- narrow result is materialized before payloads are joined back in stg_events.
with ranked as (
    select event_id, batch_id, source_row,
        row_number() over (
            partition by event_id
            order by ingested_at, batch_id, source_row
        ) as occurrence_rank
    from {{ source('bronze', 'events') }}
)
select event_id, batch_id, source_row
from ranked
where occurrence_rank = 1
