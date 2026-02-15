"""Per-card transaction features for fraud detection.

Defines:
    txn_features_ft  -- FeatureTable with windowed aggregates (online=True)

Aggregates compute per-card transaction patterns at 10m, 1h, 1d, 7d windows,
matching the Hopsworks mlfs-book reference (batch-computed here; the reference
uses Feldera streaming for the 10m/1h windows).
"""

from datetime import timedelta

import features.entities as entities
import features.sources.transactions as txn_src
import strata as st

# -- Feature table: per-card transaction aggregates --
# Windows mirror the Hopsworks mlfs-book reference:
#   10m, 1h  -- streaming in reference (Feldera), batch here
#   1d, 7d   -- batch in both

txn_features_ft = st.FeatureTable(
    name="transaction_features",
    description="Per-card transaction aggregates for fraud detection",
    source=txn_src.transactions_source,
    entity=entities.card,
    timestamp_field="datetime",
    schedule="hourly",
    online=True,
)

# -- 10-minute window (batch approximation of streaming feature) --

txn_count_10m = txn_features_ft.aggregate(
    name="txn_count_10m",
    field=st.Field(
        dtype="int64", description="Transaction count in last 10 minutes", ge=0
    ),
    column="amount",
    function="count",
    window=timedelta(minutes=10),
)

txn_amount_sum_10m = txn_features_ft.aggregate(
    name="txn_amount_sum_10m",
    field=st.Field(
        dtype="float64", description="Total amount in last 10 minutes", ge=0
    ),
    column="amount",
    function="sum",
    window=timedelta(minutes=10),
)

# -- 1-hour window (batch approximation of streaming feature) --

txn_count_1h = txn_features_ft.aggregate(
    name="txn_count_1h",
    field=st.Field(
        dtype="int64", description="Transaction count in last 1 hour", ge=0
    ),
    column="amount",
    function="count",
    window=timedelta(hours=1),
)

txn_amount_sum_1h = txn_features_ft.aggregate(
    name="txn_amount_sum_1h",
    field=st.Field(
        dtype="float64", description="Total amount in last 1 hour", ge=0
    ),
    column="amount",
    function="sum",
    window=timedelta(hours=1),
)

# -- 1-day window --

txn_count_1d = txn_features_ft.aggregate(
    name="txn_count_1d",
    field=st.Field(
        dtype="int64", description="Transaction count in last 1 day", ge=0
    ),
    column="amount",
    function="count",
    window=timedelta(days=1),
)

txn_amount_sum_1d = txn_features_ft.aggregate(
    name="txn_amount_sum_1d",
    field=st.Field(
        dtype="float64", description="Total amount in last 1 day", ge=0
    ),
    column="amount",
    function="sum",
    window=timedelta(days=1),
)

# -- 7-day window --

txn_count_7d = txn_features_ft.aggregate(
    name="txn_count_7d",
    field=st.Field(
        dtype="int64", description="Transaction count in last 7 days", ge=0
    ),
    column="amount",
    function="count",
    window=timedelta(days=7),
)

txn_amount_sum_7d = txn_features_ft.aggregate(
    name="txn_amount_sum_7d",
    field=st.Field(
        dtype="float64", description="Total amount in last 7 days", ge=0
    ),
    column="amount",
    function="sum",
    window=timedelta(days=7),
)

# Is-fraud label (latest value via 1d avg -- used as Dataset label)
is_fraud = txn_features_ft.aggregate(
    name="is_fraud",
    field=st.Field(
        dtype="float64", description="Fraud label (0=legit, 1=fraud)"
    ),
    column="is_fraud",
    function="avg",
    window=timedelta(days=1),
)
