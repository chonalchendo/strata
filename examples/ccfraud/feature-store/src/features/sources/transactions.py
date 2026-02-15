"""Transaction data source for fraud detection.

Defines:
    transactions_source  -- BatchSource for raw transaction CSV
    TransactionsSchema   -- Schema describing raw transaction columns
    transactions_st      -- SourceTable registering raw transactions
"""

import features.entities as entities
import strata as st

# -- Source --

transactions_source = st.BatchSource(
    name="Credit card transactions",
    description="Raw credit card transaction data",
    config=st.LocalSourceConfig(path="data/transactions.csv", format="csv"),
    timestamp_field="datetime",
)


class TransactionsSchema(st.Schema):
    t_id = st.Field(description="Transaction ID", dtype="string", not_null=True)
    cc_num = st.Field(
        description="Credit card number", dtype="string", not_null=True
    )
    merchant_id = st.Field(
        description="Merchant ID", dtype="string", not_null=True
    )
    amount = st.Field(description="Transaction amount", dtype="float64", ge=0)
    datetime = st.Field(description="Transaction timestamp", dtype="datetime")
    ip_address = st.Field(
        description="IP address of transaction", dtype="string"
    )
    card_present = st.Field(
        description="Whether card was physically present", dtype="int64"
    )
    is_fraud = st.Field(
        description="Fraud label (0=legit, 1=fraud)", dtype="int64"
    )
    latitude = st.Field(description="Transaction latitude", dtype="float64")
    longitude = st.Field(description="Transaction longitude", dtype="float64")


# -- Source table --

transactions_st = st.SourceTable(
    name="transactions",
    description="Raw credit card transactions",
    source=transactions_source,
    entity=entities.card,
    timestamp_field="datetime",
    schema=TransactionsSchema,
)
