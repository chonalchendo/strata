-- stg_events: Clean and deduplicate raw event data.
-- Deduplicates by event_id (keeps first occurrence), casts types,
-- and defaults null amounts to 0.

with source as (
    select * from {{ source('landing', 'events_raw') }}
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by event_id
            order by event_ts
        ) as row_num
    from source
),

cleaned as (
    select
        cast(event_id as string)       as event_id,
        cast(user_id as string)        as user_id,
        cast(product_id as string)     as product_id,
        cast(session_id as string)     as session_id,
        cast(event_type as string)     as event_type,
        cast(event_ts as timestamp)    as event_ts,
        coalesce(cast(amount as decimal(10,2)), 0) as amount,
        cast(device as string)         as device,
        cast(page_dwell_seconds as int) as page_dwell_seconds
    from deduplicated
    where row_num = 1
)

select * from cleaned
