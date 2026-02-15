"""Cross-entity user-product features — diamond DAG node.

Defines:
    user_product_features_ft  -- FeatureTable derived from user_features (online=True)

Computes derived user features that enhance recommendation scoring.
This table creates the diamond DAG pattern:
    events -> user_features -> user_product_features
    events -> product_features -> (used in dataset)
"""

from datetime import timedelta

import features.entities as entities
import features.tables.user_features as user_ft
import strata as st

# -- Feature table: derived user-product features --
# Source is user_features FeatureTable to create DAG dependency.

user_product_features_ft = st.FeatureTable(
    name="user_product_features",
    description="Derived user features for recommendation scoring",
    source=user_ft.user_features_ft,
    entity=entities.user,
    timestamp_field="event_ts",
    schedule="daily",
    online=True,
)

# -- Derived aggregates from user_features --

user_purchase_frequency = user_product_features_ft.aggregate(
    name="user_purchase_frequency",
    field=st.Field(
        dtype="float64",
        description="Purchase frequency (purchases per 30d)",
        ge=0,
    ),
    column="total_purchases_30d",
    function="avg",
    window=timedelta(days=30),
)

user_avg_spend = user_product_features_ft.aggregate(
    name="user_avg_spend",
    field=st.Field(
        dtype="float64",
        description="Average spend per period",
    ),
    column="total_spend_30d",
    function="avg",
    window=timedelta(days=30),
)
