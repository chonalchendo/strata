"""Dataset definition for product recommendations.

Groups features from user, product, and session tables for training
a recommendation model. Uses session has_purchase-like signals
as the implicit label via user purchase features.
"""

import features.tables.product_features as product_ft
import features.tables.user_features as user_ft
import features.tables.user_product_features as up_ft
import strata as st

recommendations = st.Dataset(
    name="recommendations",
    description="Features for product recommendation model",
    features=[
        # User engagement
        user_ft.user_features_ft.total_purchases_30d,
        user_ft.user_features_ft.total_spend_30d,
        user_ft.user_features_ft.total_views_7d,
        user_ft.user_features_ft.avg_session_duration_7d,
        # Product popularity
        product_ft.product_features_ft.view_count_7d,
        product_ft.product_features_ft.purchase_count_30d,
        product_ft.product_features_ft.unique_buyers_30d,
        product_ft.product_features_ft.avg_purchase_amount_30d,
        # Cross-entity
        up_ft.user_product_features_ft.user_purchase_frequency,
        up_ft.user_product_features_ft.user_avg_spend,
    ],
)
