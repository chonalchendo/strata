"""Product-level feature aggregations from browsing/purchase events.

Defines:
    product_features_ft  -- FeatureTable with 7d/30d windowed aggregates (online=True)

Computes per-product popularity and purchase signals for recommendations.
"""

from datetime import timedelta

import features.entities as entities
import features.sources.events as events_src
import strata as st

# -- Feature table: per-product aggregates --

product_features_ft = st.FeatureTable(
    name="product_features",
    description="Per-product popularity and purchase features",
    source=events_src.events_source,
    entity=entities.product,
    timestamp_field="event_ts",
    schedule="daily",
    online=True,
)

# -- 7-day view aggregates --

view_count_7d = product_features_ft.aggregate(
    name="view_count_7d",
    field=st.Field(
        dtype="int64", description="Number of views in last 7 days", ge=0
    ),
    column="page_dwell_seconds",
    function="count",
    window=timedelta(days=7),
)

# -- 30-day purchase aggregates --

purchase_count_30d = product_features_ft.aggregate(
    name="purchase_count_30d",
    field=st.Field(
        dtype="int64", description="Number of purchases in last 30 days", ge=0
    ),
    column="amount",
    function="count",
    window=timedelta(days=30),
)

unique_buyers_30d = product_features_ft.aggregate(
    name="unique_buyers_30d",
    field=st.Field(
        dtype="int64",
        description="Number of distinct buyers in last 30 days",
        ge=0,
    ),
    column="user_id",
    function="count_distinct",
    window=timedelta(days=30),
)

avg_purchase_amount_30d = product_features_ft.aggregate(
    name="avg_purchase_amount_30d",
    field=st.Field(
        dtype="float64",
        description="Average purchase amount in last 30 days",
    ),
    column="amount",
    function="avg",
    window=timedelta(days=30),
)
