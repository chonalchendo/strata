"""Account data source for fraud detection.

Defines:
    accounts_source  -- BatchSource for account details CSV
    AccountsSchema   -- Schema describing account columns
    accounts_st      -- SourceTable registering account reference data

Account data links customers to banks and provides home country
information used in geographic risk analysis.
"""

import features.entities as entities
import strata as st

# -- Source --

accounts_source = st.BatchSource(
    name="Account details",
    description="Customer account reference data",
    config=st.LocalSourceConfig(path="data/accounts.csv", format="csv"),
)


class AccountsSchema(st.Schema):
    account_id = st.Field(description="Account ID", dtype="string", not_null=True)
    bank_id = st.Field(description="Bank ID (FK)", dtype="string", not_null=True)
    home_country = st.Field(description="Account holder home country", dtype="string")
    email = st.Field(description="Account holder email", dtype="string")


# -- Source table --

accounts_st = st.SourceTable(
    name="accounts",
    description="Customer account reference data",
    source=accounts_source,
    entity=entities.account,
    schema=AccountsSchema,
)
