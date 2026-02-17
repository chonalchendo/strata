-- fct_purchases: Purchase events enriched with product category.
-- Filters to purchase events only and joins with stg_products
-- for category enrichment.

with events as (
    select * from {{ ref('stg_events') }}
    where event_type = 'purchase'
),

products as (
    select
        product_id,
        category
    from {{ ref('stg_products') }}
),

purchases as (
    select
        e.event_id,
        e.user_id,
        e.product_id,
        e.amount,
        e.event_ts,
        p.category
    from events e
    left join products p
        on e.product_id = p.product_id
)

select * from purchases
