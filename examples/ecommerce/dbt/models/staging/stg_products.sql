-- stg_products: Normalize and deduplicate raw product data.
-- Deduplicates by product_id (keeps first occurrence), lowercases
-- category names, casts price to decimal(10,2).

with source as (
    select * from {{ source('landing', 'products_raw') }}
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by product_id
            order by product_id
        ) as row_num
    from source
),

cleaned as (
    select
        cast(product_id as string)               as product_id,
        cast(brand as string)                    as brand,
        lower(trim(cast(category as string)))    as category,
        cast(price as decimal(10,2))             as price,
        cast(created_at as timestamp)            as created_at
    from deduplicated
    where row_num = 1
)

select * from cleaned
