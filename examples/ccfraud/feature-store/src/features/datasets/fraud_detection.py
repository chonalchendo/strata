"""Dataset definition for credit card fraud detection.

Groups features from transaction feature tables into a single Dataset used for
training and inference pipelines. Mirrors the Hopsworks mlfs-book reference's
``cc_fraud_fv`` feature view with 8 windowed aggregations (count + sum at
10m, 1h, 1d, 7d windows). The is_fraud field serves as the label for
supervised learning.
"""

import features.tables.transaction_features as txn_ft
import strata as st

fraud_detection = st.Dataset(
    name="fraud_detection",
    description="Features for credit card fraud detection model",
    label=txn_ft.txn_features_ft.is_fraud,
    features=[
        # 10-minute window (streaming in reference, batch here)
        txn_ft.txn_features_ft.txn_count_10m,
        txn_ft.txn_features_ft.txn_amount_sum_10m,
        # 1-hour window (streaming in reference, batch here)
        txn_ft.txn_features_ft.txn_count_1h,
        txn_ft.txn_features_ft.txn_amount_sum_1h,
        # 1-day window
        txn_ft.txn_features_ft.txn_count_1d,
        txn_ft.txn_features_ft.txn_amount_sum_1d,
        # 7-day window
        txn_ft.txn_features_ft.txn_count_7d,
        txn_ft.txn_features_ft.txn_amount_sum_7d,
    ],
)
