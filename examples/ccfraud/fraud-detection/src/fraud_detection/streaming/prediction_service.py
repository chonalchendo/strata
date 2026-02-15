"""Prediction service -- consumes transactions, looks up features, publishes predictions.

Long-running service that:
    1. Consumes transactions from ``ccfraud.transactions``
    2. Looks up pre-computed features via ``ds.lookup_features()``
    3. Runs the trained XGBoost model for prediction
    4. Publishes prediction results to ``ccfraud.predictions``

Usage:
    python -m fraud_detection.streaming.prediction_service
    python -m fraud_detection.streaming.prediction_service --debug
"""

from __future__ import annotations

import argparse
import signal
import time
from pathlib import Path

import confluent_kafka as ck
import numpy as np
from loguru import logger

import fraud_detection.streaming as streaming
import fraud_detection.streaming.config as cfg

# Path to the feature store's strata.yaml (relative to fraud-detection/ root)
FEATURE_STORE_CONFIG = Path(__file__).parent.parent.parent.parent.parent / "feature-store" / "strata.yaml"


class PredictionService:
    """Consumes transactions, enriches with features, and publishes predictions."""

    def __init__(
        self,
        model_path: str = "models/fraud_model.joblib",
    ) -> None:
        import joblib
        import strata as st

        # Load model
        path = Path(model_path)
        if not path.exists():
            msg = f"Model not found at {path}. Run training pipeline first."
            raise FileNotFoundError(msg)
        self._model = joblib.load(path)
        logger.info("Loaded model from {}", path)

        # Connect to the feature store
        self._project = st.connect(config_path=str(FEATURE_STORE_CONFIG))
        self._dataset = self._project.get_dataset("fraud_detection")
        self._feature_columns = self._dataset.feature_columns
        logger.info("Connected to feature store (features: {})", self._feature_columns)

        # Kafka consumer and producer
        self._consumer = ck.Consumer(
            cfg.consumer_config(
                group_id="ccfraud-prediction-service",
                client_id="ccfraud-prediction-consumer",
            )
        )
        self._consumer.subscribe([streaming.TRANSACTIONS_TOPIC])

        self._producer = ck.Producer(
            cfg.producer_config("ccfraud-prediction-producer")
        )

        self._running = False
        self._processed = 0
        self._errors = 0

    def _predict(self, txn: dict) -> dict | None:
        """Look up features and run prediction for a transaction."""
        cc_num = txn.get("cc_num")
        if not cc_num:
            return None

        # Look up pre-computed features from online store
        t0 = time.perf_counter()
        feature_row = self._dataset.lookup_features({"cc_num": cc_num})
        elapsed_ms = (time.perf_counter() - t0) * 1000
        logger.debug("lookup_features cc_num={} took {:.1f}ms", cc_num, elapsed_ms)

        # Extract feature values in training order
        feature_values = []
        for col in self._feature_columns:
            if col in feature_row.column_names:
                values = feature_row.column(col).to_pylist()
                feature_values.append(values[0] if values else None)
            else:
                feature_values.append(None)

        logger.debug("Feature values for {}: {}", cc_num, feature_values)

        # If all features are None, entity not found in online store
        if all(v is None for v in feature_values):
            return {
                "t_id": txn.get("t_id"),
                "cc_num": cc_num,
                "amount": txn.get("amount"),
                "datetime": txn.get("datetime"),
                "merchant_id": txn.get("merchant_id"),
                "fraud_probability": 0.0,
                "is_fraud_predicted": False,
                "is_fraud_actual": txn.get("is_fraud", 0),
                "features_found": False,
            }

        # Replace None with 0 for model input
        x = np.array([[v if v is not None else 0.0 for v in feature_values]])
        fraud_proba = float(self._model.predict_proba(x)[0, 1])
        is_fraud_pred = bool(self._model.predict(x)[0])

        return {
            "t_id": txn.get("t_id"),
            "cc_num": cc_num,
            "amount": txn.get("amount"),
            "datetime": txn.get("datetime"),
            "merchant_id": txn.get("merchant_id"),
            "fraud_probability": round(fraud_proba, 4),
            "is_fraud_predicted": is_fraud_pred,
            "is_fraud_actual": txn.get("is_fraud", 0),
            "features_found": True,
        }

    def run(self) -> None:
        """Run the prediction service loop."""
        self._running = True
        logger.info("Consuming from: {}", streaming.TRANSACTIONS_TOPIC)
        logger.info("Publishing to:  {}", streaming.PREDICTIONS_TOPIC)
        logger.info("Waiting for transactions...")

        while self._running:
            msg = self._consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == ck.KafkaError._PARTITION_EOF:
                    continue
                logger.debug("Consumer error: {}", msg.error())
                continue

            try:
                txn = cfg.deserialize(msg.value())
                prediction = self._predict(txn)

                if prediction is not None:
                    self._producer.produce(
                        streaming.PREDICTIONS_TOPIC,
                        key=msg.key(),
                        value=cfg.serialize(prediction),
                    )
                    self._producer.poll(0)
                    self._processed += 1

                    flag = " [FRAUD]" if prediction["is_fraud_predicted"] else ""
                    logger.info(
                        "[{:>5d}] {} cc={}... p={:.3f}{}",
                        self._processed,
                        prediction["t_id"],
                        prediction["cc_num"][:8],
                        prediction["fraud_probability"],
                        flag,
                    )

            except Exception as exc:
                self._errors += 1
                logger.info("Error processing message: {}", exc)
                logger.opt(exception=True).debug("Message processing error")
                continue

        self._consumer.close()
        self._producer.flush(timeout=10)
        logger.info(
            "Prediction service stopped. Processed: {}, Errors: {}",
            self._processed,
            self._errors,
        )

    def stop(self) -> None:
        """Signal the service to stop."""
        self._running = False


def main() -> None:
    """CLI entry point for the prediction service."""
    parser = argparse.ArgumentParser(
        description="Consume transactions, enrich with features, publish predictions"
    )
    parser.add_argument(
        "--debug", action="store_true",
        help="Enable DEBUG-level logging",
    )
    parser.add_argument(
        "--model", default="models/fraud_model.joblib",
        help="Path to trained model (default: models/fraud_model.joblib)",
    )
    args = parser.parse_args()

    cfg.setup_logging(debug=args.debug)

    service = PredictionService(model_path=args.model)

    def _handle_sigint(signum, frame):
        logger.info("Shutting down prediction service...")
        service.stop()

    signal.signal(signal.SIGINT, _handle_sigint)

    service.run()


if __name__ == "__main__":
    main()
