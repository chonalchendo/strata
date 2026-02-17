-- dim_users: User dimension with derived fields.
-- Adds is_premium flag based on business rules.
-- This gold-layer table becomes a Strata source for user-level features.

with users as (
    select * from {{ ref('stg_users') }}
),

enriched as (
    select
        user_id,
        email,
        country,
        signup_date,
        -- Placeholder premium logic: users who signed up more than
        -- 365 days ago are considered premium. Replace with actual
        -- business rules (e.g., subscription status, spend tier).
        case
            when datediff(day, signup_date, current_timestamp()) > 365
            then true
            else false
        end as is_premium
    from users
)

select * from enriched
