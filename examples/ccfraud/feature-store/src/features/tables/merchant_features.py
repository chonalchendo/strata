"""Per-merchant transaction features for fraud detection.

Defines:
    merchant_ft  -- FeatureTable with merchant-level aggregates (online=True)

Merchant features capture per-merchant transaction patterns mirroring the
Hopsworks mlfs-book reference, which tracks chargeback counts at day/week/month
windows. Here we use transaction count aggregates at the same windows as a
batch-computable proxy.

Uses the transaction source (not the merchant source) because we're aggregating
transaction data at the merchant level.
"""

from datetime import timedelta

import features.entities as entities
import features.sources.transactions as txn_src
import strata as st

# -- Feature table: merchant transaction aggregates --
# Mirrors the Hopsworks reference's cnt_chargeback_prev_day/week/month
# fields using transaction count proxies at matching windows.

merchant_ft = st.FeatureTable(
    name="merchant_features",
    description="Per-merchant transaction aggregates",
    source=txn_src.transactions_source,
    entity=entities.merchant,
    timestamp_field="datetime",
    schedule="daily",
    online=True,
)

# 1-day count (mirrors cnt_chargeback_prev_day)
merchant_txn_count_1d = merchant_ft.aggregate(
    name="merchant_txn_count_1d",
    field=st.Field(
        dtype="int64",
        description="Merchant transaction count in last 1 day",
        ge=0,
    ),
    column="amount",
    function="count",
    window=timedelta(days=1),
)

# 7-day count (mirrors cnt_chargeback_prev_week)
merchant_txn_count_7d = merchant_ft.aggregate(
    name="merchant_txn_count_7d",
    field=st.Field(
        dtype="int64",
        description="Merchant transaction count in last 7 days",
        ge=0,
    ),
    column="amount",
    function="count",
    window=timedelta(days=7),
)

# 30-day count (mirrors cnt_chargeback_prev_month)
merchant_txn_count_30d = merchant_ft.aggregate(
    name="merchant_txn_count_30d",
    field=st.Field(
        dtype="int64",
        description="Merchant transaction count in last 30 days",
        ge=0,
    ),
    column="amount",
    function="count",
    window=timedelta(days=30),
)
