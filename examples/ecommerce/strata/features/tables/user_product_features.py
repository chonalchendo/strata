"""Cross-entity user-product features for recommendation scoring.

Defines:
    user_product_features_ft  -- FeatureTable with derived user engagement features (online=True)

Computes user-level purchase and engagement patterns from events,
complementing user_features with additional scoring signals.
"""

from datetime import timedelta

import features.entities as entities
import features.sources.events as events_src
import strata as st

# -- Feature table: user-product interaction features --

user_product_features_ft = st.FeatureTable(
    name="user_product_features",
    description="User engagement features for recommendation scoring",
    source=events_src.events_source,
    entity=entities.user,
    timestamp_field="event_ts",
    schedule="daily",
    online=True,
)

# -- Engagement aggregates --

user_purchase_frequency = user_product_features_ft.aggregate(
    name="user_purchase_frequency",
    field=st.Field(
        dtype="float64",
        description="Purchase frequency (count in 30d)",
        ge=0,
    ),
    column="amount",
    function="count",
    window=timedelta(days=30),
)

user_avg_spend = user_product_features_ft.aggregate(
    name="user_avg_spend",
    field=st.Field(
        dtype="float64",
        description="Average spend per event in 30d",
    ),
    column="amount",
    function="avg",
    window=timedelta(days=30),
)
