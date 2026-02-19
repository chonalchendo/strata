-- stg_users: Standardize and deduplicate raw user data.
-- Deduplicates by user_id (keeps latest signup), trims and lowercases
-- country codes, casts signup_date to timestamp.

with source as (
    select * from {{ source('landing', 'users_raw') }}
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by user_id
            order by signup_date desc
        ) as row_num
    from source
),

cleaned as (
    select
        cast(user_id as string)                  as user_id,
        lower(trim(cast(country as string)))     as country,
        cast(age_group as string)                as age_group,
        cast(account_type as string)             as account_type,
        cast(signup_date as timestamp)           as signup_date
    from deduplicated
    where row_num = 1
)

select * from cleaned
