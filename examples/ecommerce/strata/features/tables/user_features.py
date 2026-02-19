"""User-level feature aggregations from browsing/purchase events.

Defines:
    user_features_ft  -- FeatureTable with 7d/30d windowed aggregates (online=True)

Computes per-user engagement and spending patterns for recommendations.
"""

from datetime import timedelta

import features.entities as entities
import features.sources.events as events_src
import strata as st
import strata.checks as checks

# -- Feature table: per-user aggregates --

user_features_ft = st.FeatureTable(
    name="user_features",
    description="Per-user engagement and spending features",
    source=events_src.events_source,
    entity=entities.user,
    timestamp_field="event_ts",
    schedule="daily",
    online=True,
    sla=checks.SLA(
        max_staleness=timedelta(hours=24),
        min_row_count=100,
        severity="warn",
    ),
)

# -- 30-day purchase aggregates --

total_purchases_30d = user_features_ft.aggregate(
    name="total_purchases_30d",
    field=st.Field(
        dtype="int64", description="Number of purchases in last 30 days", ge=0
    ),
    column="amount",
    function="count",
    window=timedelta(days=30),
)

total_spend_30d = user_features_ft.aggregate(
    name="total_spend_30d",
    field=st.Field(
        dtype="float64", description="Total spend in last 30 days", ge=0
    ),
    column="amount",
    function="sum",
    window=timedelta(days=30),
)

# -- 7-day engagement aggregates --

total_views_7d = user_features_ft.aggregate(
    name="total_views_7d",
    field=st.Field(
        dtype="int64", description="Number of page views in last 7 days", ge=0
    ),
    column="page_dwell_seconds",
    function="count",
    window=timedelta(days=7),
)

avg_session_duration_7d = user_features_ft.aggregate(
    name="avg_session_duration_7d",
    field=st.Field(
        dtype="float64", description="Average dwell time in last 7 days"
    ),
    column="page_dwell_seconds",
    function="avg",
    window=timedelta(days=7),
)
