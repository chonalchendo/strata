"""Entity definitions for the e-commerce recommendations feature store.

Defines the entity hierarchy:
    user     -- keyed by user_id (e-commerce customer)
    product  -- keyed by product_id (catalog item)
    session  -- keyed by session_id (browsing session)
"""

import strata as st

user = st.Entity(
    name="user",
    description="E-commerce user",
    join_keys=["user_id"],
)

product = st.Entity(
    name="product",
    description="Product in catalog",
    join_keys=["product_id"],
)

session = st.Entity(
    name="session",
    description="User browsing session",
    join_keys=["session_id"],
)
