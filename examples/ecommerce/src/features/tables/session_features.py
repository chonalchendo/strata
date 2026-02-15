"""Session-level feature aggregations from browsing events.

Defines:
    session_features_ft  -- FeatureTable with per-session aggregates

Computes per-session engagement signals (events, dwell time, products viewed).
"""

from datetime import timedelta

import features.entities as entities
import features.sources.events as events_src
import strata as st

# -- Feature table: per-session aggregates --

session_features_ft = st.FeatureTable(
    name="session_features",
    description="Per-session engagement features",
    source=events_src.events_source,
    entity=entities.session,
    timestamp_field="event_ts",
    schedule="hourly",
)

# -- Session aggregates (full window) --

event_count = session_features_ft.aggregate(
    name="event_count",
    field=st.Field(
        dtype="int64", description="Number of events in session", ge=1
    ),
    column="page_dwell_seconds",
    function="count",
    window=timedelta(days=365),  # Effectively unbounded within session
)

total_dwell_seconds = session_features_ft.aggregate(
    name="total_dwell_seconds",
    field=st.Field(
        dtype="int64", description="Total time spent in session", ge=0
    ),
    column="page_dwell_seconds",
    function="sum",
    window=timedelta(days=365),
)

unique_products_viewed = session_features_ft.aggregate(
    name="unique_products_viewed",
    field=st.Field(
        dtype="int64", description="Distinct products viewed in session", ge=0
    ),
    column="product_id",
    function="count_distinct",
    window=timedelta(days=365),
)
