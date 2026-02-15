"""Transaction producer -- generates synthetic transactions and publishes to Kafka.

Generates credit card transactions at a configurable TPS rate and publishes
them as JSON messages to the ``ccfraud.transactions`` Kafka topic. Reuses the
same constants and fraud patterns as ``scripts/generate_data.py``.

Usage:
    python -m fraud_detection.streaming.producer
    python -m fraud_detection.streaming.producer --tps 10 --fraud-rate 0.05 --count 500
    python -m fraud_detection.streaming.producer --debug
"""

from __future__ import annotations

import argparse
import random
import signal
import time
from datetime import datetime, timezone

import confluent_kafka as ck
from loguru import logger

import fraud_detection.streaming as streaming
import fraud_detection.streaming.config as cfg

# --- Constants (mirrored from scripts/generate_data.py) ---

MERCHANT_CATEGORIES = [
    "electronics",
    "grocery",
    "travel",
    "restaurant",
    "gas_station",
    "clothing",
    "entertainment",
    "health",
    "home_improvement",
    "online_retail",
]

COUNTRIES = ["US", "UK", "DE", "FR", "NL", "SE", "CA", "AU", "JP", "BR"]

CITY_COORDS = [
    (40.7128, -74.0060),
    (51.5074, -0.1278),
    (52.5200, 13.4050),
    (48.8566, 2.3522),
    (52.3676, 4.9041),
    (59.3293, 18.0686),
    (43.6532, -79.3832),
    (-33.8688, 151.2093),
    (35.6762, 139.6503),
    (-23.5505, -46.6333),
]

# Pre-generated merchant pool (same logic as generate_data.py)
_MERCHANTS: list[dict] = []
_MERCHANT_IDS: list[str] = []


def _init_merchants(n: int = 50) -> None:
    """Initialize the merchant pool (called once)."""
    global _MERCHANTS, _MERCHANT_IDS  # noqa: PLW0603
    if _MERCHANTS:
        return
    for i in range(n):
        city_idx = i % len(CITY_COORDS)
        lat, lon = CITY_COORDS[city_idx]
        _MERCHANTS.append({
            "merchant_id": f"M{i + 1:04d}",
            "category": MERCHANT_CATEGORIES[i % len(MERCHANT_CATEGORIES)],
            "latitude": lat,
            "longitude": lon,
        })
    _MERCHANT_IDS = [m["merchant_id"] for m in _MERCHANTS]


def _load_card_numbers() -> list[str]:
    """Load card numbers from the generated cards.csv."""
    import csv
    from pathlib import Path

    cards_path = Path(__file__).parent.parent.parent.parent.parent / "feature-store" / "data" / "cards.csv"
    if not cards_path.exists():
        logger.info("Card file {} not found — using synthetic card numbers", cards_path)
        rng = random.Random(42)
        return [
            f"{rng.randint(4000, 5999):04d}{rng.randint(0, 9999):04d}"
            f"{rng.randint(0, 9999):04d}{rng.randint(0, 9999):04d}"
            for _ in range(300)
        ]

    with open(cards_path) as f:
        reader = csv.DictReader(f)
        return [row["cc_num"] for row in reader]


class TransactionProducer:
    """Generates synthetic transactions and publishes them to Kafka."""

    def __init__(
        self,
        tps: float = 1.0,
        fraud_rate: float = 0.05,
        count: int | None = None,
        seed: int = 42,
    ) -> None:
        self.tps = tps
        self.fraud_rate = fraud_rate
        self.count = count
        self.seed = seed
        self.rng = random.Random(seed)
        self._running = False
        self._produced = 0

        _init_merchants()
        self._cc_nums = _load_card_numbers()
        self._producer = ck.Producer(cfg.producer_config("ccfraud-txn-producer"))

    def _generate_transaction(self, seq: int) -> dict:
        """Generate a single synthetic transaction."""
        is_fraud = self.rng.random() < self.fraud_rate
        cc_num = self.rng.choice(self._cc_nums)
        merchant = self.rng.choice(_MERCHANTS)
        now = datetime.now(tz=timezone.utc)

        if is_fraud:
            amount = round(self.rng.uniform(500, 5000), 2)
        else:
            category = merchant["category"]
            if category in ("grocery", "gas_station"):
                amount = round(self.rng.uniform(5, 150), 2)
            elif category in ("electronics", "travel"):
                amount = round(self.rng.uniform(50, 800), 2)
            elif category in ("restaurant", "entertainment"):
                amount = round(self.rng.uniform(10, 200), 2)
            else:
                amount = round(self.rng.uniform(10, 500), 2)

        ip_address = (
            f"{self.rng.randint(1, 255)}.{self.rng.randint(0, 255)}"
            f".{self.rng.randint(0, 255)}.{self.rng.randint(1, 254)}"
        )
        card_present = (
            0 if (is_fraud and self.rng.random() < 0.8) else int(self.rng.random() < 0.7)
        )

        return {
            "t_id": f"S{seq:08d}",
            "cc_num": cc_num,
            "merchant_id": merchant["merchant_id"],
            "amount": amount,
            "datetime": now.strftime("%Y-%m-%d %H:%M:%S"),
            "ip_address": ip_address,
            "card_present": card_present,
            "is_fraud": int(is_fraud),
            "latitude": round(
                merchant["latitude"] + self.rng.uniform(-0.01, 0.01), 6
            ),
            "longitude": round(
                merchant["longitude"] + self.rng.uniform(-0.01, 0.01), 6
            ),
        }

    def _delivery_callback(self, err: ck.KafkaError | None, msg: ck.Message) -> None:
        """Log delivery result."""
        if err is not None:
            logger.debug("Delivery failed for {}: {}", msg.key(), err)

    def run(self) -> None:
        """Run the producer loop with drift-correcting rate limiter."""
        self._running = True
        interval = 1.0 / self.tps
        batch_size = min(10, max(1, int(self.tps)))
        seq = 0

        logger.info(
            "Starting producer: tps={}, fraud_rate={}, count={}, seed={}",
            self.tps, self.fraud_rate, self.count or "unlimited", self.seed,
        )
        logger.info("Publishing to topic: {}", streaming.TRANSACTIONS_TOPIC)

        start_time = time.monotonic()

        while self._running:
            if self.count is not None and seq >= self.count:
                logger.info("Reached count limit ({}). Flushing...", self.count)
                break

            produced_in_batch = 0

            for _ in range(batch_size):
                if self.count is not None and seq >= self.count:
                    break

                txn = self._generate_transaction(seq)
                logger.debug("Generated txn {}: cc={} amount={:.2f} fraud={}",
                             txn["t_id"], txn["cc_num"][:8], txn["amount"], txn["is_fraud"])
                self._producer.produce(
                    streaming.TRANSACTIONS_TOPIC,
                    key=txn["t_id"].encode("utf-8"),
                    value=cfg.serialize(txn),
                    callback=self._delivery_callback,
                )
                seq += 1
                produced_in_batch += 1
                self._produced += 1

            self._producer.poll(0)

            # Log progress
            elapsed = time.monotonic() - start_time
            actual_tps = seq / elapsed if elapsed > 0 else 0
            logger.info(
                "[{:>7d}] published {} txns (actual: {:.1f} tps)",
                seq, produced_in_batch, actual_tps,
            )

            # Drift-correcting sleep
            expected_time = seq * interval
            drift = expected_time - (time.monotonic() - start_time)
            if drift > 0:
                time.sleep(drift)

        self._producer.flush(timeout=10)
        elapsed = time.monotonic() - start_time
        logger.info(
            "Producer stopped. Published {} transactions in {:.1f}s ({:.1f} tps)",
            self._produced, elapsed, self._produced / elapsed if elapsed > 0 else 0,
        )

    def stop(self) -> None:
        """Signal the producer to stop."""
        self._running = False


def main() -> None:
    """CLI entry point for the transaction producer."""
    parser = argparse.ArgumentParser(
        description="Publish synthetic credit card transactions to Kafka"
    )
    parser.add_argument(
        "--tps", type=float, default=1.0,
        help="Transactions per second (default: 1.0)",
    )
    parser.add_argument(
        "--fraud-rate", type=float, default=0.05,
        help="Fraction of fraudulent transactions (default: 0.05)",
    )
    parser.add_argument(
        "--count", type=int, default=None,
        help="Total transactions to produce (default: unlimited)",
    )
    parser.add_argument(
        "--seed", type=int, default=42,
        help="Random seed (default: 42)",
    )
    parser.add_argument(
        "--debug", action="store_true",
        help="Enable DEBUG-level logging",
    )
    args = parser.parse_args()

    cfg.setup_logging(debug=args.debug)

    producer = TransactionProducer(
        tps=args.tps,
        fraud_rate=args.fraud_rate,
        count=args.count,
        seed=args.seed,
    )

    def _handle_sigint(signum, frame):
        logger.info("Shutting down producer...")
        producer.stop()

    signal.signal(signal.SIGINT, _handle_sigint)

    producer.run()


if __name__ == "__main__":
    main()
