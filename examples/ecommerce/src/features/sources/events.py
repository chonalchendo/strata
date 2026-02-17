"""Event data source for the e-commerce recommendations feature store.

Defines:
    events_source  -- BatchSource for browsing/purchase events CSV
    EventsSchema   -- Schema describing event columns
    events_st      -- SourceTable registering event data
"""

import features.entities as entities
import strata as st

# -- Source --

events_source = st.BatchSource(
    name="Browsing and purchase events",
    description="User browsing, cart, purchase, and return events",
    config=st.DatabricksSourceConfig(
        catalog="ecommerce",
        schema_name="gold",
        table="fct_events",
    ),
    timestamp_field="event_ts",
)


class EventsSchema(st.Schema):
    event_id = st.Field(description="Event identifier", dtype="string", not_null=True)
    user_id = st.Field(description="User who triggered the event", dtype="string", not_null=True)
    product_id = st.Field(description="Product involved", dtype="string", not_null=True)
    session_id = st.Field(description="Browsing session", dtype="string", not_null=True)
    event_type = st.Field(
        description="Type of event",
        dtype="string",
        allowed_values=["view", "add_to_cart", "purchase", "return"],
    )
    event_ts = st.Field(description="Event timestamp", dtype="datetime")
    amount = st.Field(description="Transaction amount (purchases/returns only)", dtype="float64", ge=0)
    device = st.Field(
        description="Device type",
        dtype="string",
        allowed_values=["mobile", "desktop", "tablet"],
    )
    page_dwell_seconds = st.Field(description="Time spent on page", dtype="int64", ge=0)


# -- Source table --

events_st = st.SourceTable(
    name="events",
    description="User browsing and purchase events",
    source=events_source,
    entity=entities.session,
    timestamp_field="event_ts",
    schema=EventsSchema,
)
