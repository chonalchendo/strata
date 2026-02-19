"""Dataset definition for product recommendations.

Groups user engagement and spending features for training
a recommendation model. All features share the user entity
for point-in-time correct joins via read_features().
"""

import features.tables.user_features as user_ft
import features.tables.user_product_features as up_ft
import strata as st

recommendations = st.Dataset(
    name="recommendations",
    description="User engagement features for recommendation model",
    features=[
        # User engagement (from user_features)
        user_ft.user_features_ft.total_purchases_30d,
        user_ft.user_features_ft.total_spend_30d,
        user_ft.user_features_ft.total_views_7d,
        user_ft.user_features_ft.avg_session_duration_7d,
        # User spending patterns (from user_product_features)
        up_ft.user_product_features_ft.user_purchase_frequency,
        up_ft.user_product_features_ft.user_avg_spend,
    ],
)
