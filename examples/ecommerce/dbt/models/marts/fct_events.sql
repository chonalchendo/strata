-- fct_events: Cleaned event fact table with validated foreign keys.
-- Joins with stg_users and stg_products to ensure referential integrity.
-- This gold-layer table becomes a Strata source for feature computation.

with events as (
    select * from {{ ref('stg_events') }}
),

users as (
    select user_id from {{ ref('stg_users') }}
),

products as (
    select product_id from {{ ref('stg_products') }}
),

validated as (
    select
        e.event_id,
        e.user_id,
        e.product_id,
        e.session_id,
        e.event_type,
        e.event_ts,
        e.amount,
        e.device,
        e.page_dwell_seconds
    from events e
    -- Inner join ensures only events with valid users are included
    inner join users u
        on e.user_id = u.user_id
    -- Left join preserves events without a product (e.g., page views)
    left join products p
        on e.product_id = p.product_id
)

select * from validated
