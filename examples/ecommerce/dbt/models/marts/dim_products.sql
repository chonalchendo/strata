-- dim_products: Product dimension with price tier bucketing.
-- Adds price_tier derived field for analytical grouping.
-- This gold-layer table becomes a Strata source for product-level features.

with products as (
    select * from {{ ref('stg_products') }}
),

enriched as (
    select
        product_id,
        brand,
        category,
        price,
        created_at,
        case
            when price < 20   then 'budget'
            when price <= 100  then 'mid'
            else 'premium'
        end as price_tier
    from products
)

select * from enriched
