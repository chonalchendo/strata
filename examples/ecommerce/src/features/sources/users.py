"""User data source for the e-commerce recommendations feature store.

Defines:
    users_source  -- BatchSource for user demographics CSV
    UsersSchema   -- Schema describing user columns
    users_st      -- SourceTable registering user data
"""

import features.entities as entities
import strata as st

# -- Source --

users_source = st.BatchSource(
    name="User demographics",
    description="User signup and demographic data",
    config=st.DatabricksSourceConfig(
        catalog="ecommerce",
        schema_name="gold",
        table="dim_users",
    ),
    timestamp_field="signup_date",
)


class UsersSchema(st.Schema):
    user_id = st.Field(description="User identifier", dtype="string", not_null=True)
    signup_date = st.Field(description="Account creation date", dtype="datetime")
    country = st.Field(
        description="User country",
        dtype="string",
        allowed_values=["US", "UK", "DE", "FR", "JP"],
    )
    age_group = st.Field(
        description="Age group bucket",
        dtype="string",
        allowed_values=["18-24", "25-34", "35-44", "45-54", "55+"],
    )
    account_type = st.Field(
        description="Account tier",
        dtype="string",
        allowed_values=["free", "premium"],
    )


# -- Source table --

users_st = st.SourceTable(
    name="users",
    description="User demographics and account data",
    source=users_source,
    entity=entities.user,
    timestamp_field="signup_date",
    schema=UsersSchema,
)
