"""Merchant data source for fraud detection.

Defines:
    merchants_source  -- BatchSource for merchant details CSV
    MerchantsSchema   -- Schema describing merchant columns
    merchants_st      -- SourceTable registering merchant reference data
"""

import features.entities as entities
import strata as st

# -- Source --

merchants_source = st.BatchSource(
    name="Merchant details",
    description="Merchant reference data with categories and locations",
    config=st.LocalSourceConfig(path="data/merchants.csv", format="csv"),
)


class MerchantsSchema(st.Schema):
    merchant_id = st.Field(description="Merchant ID", dtype="string", not_null=True)
    merchant_name = st.Field(description="Merchant name", dtype="string")
    category = st.Field(description="Merchant category", dtype="string")
    country = st.Field(description="Merchant country", dtype="string")
    latitude = st.Field(description="Merchant latitude", dtype="float64")
    longitude = st.Field(description="Merchant longitude", dtype="float64")


# -- Source table --

merchants_st = st.SourceTable(
    name="merchants",
    description="Merchant reference data",
    source=merchants_source,
    entity=entities.merchant,
    schema=MerchantsSchema,
)
