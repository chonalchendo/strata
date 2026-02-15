"""Kafka configuration helpers, shared constants, and logging setup."""

from __future__ import annotations

import json
import sys

from loguru import logger

import fraud_detection.streaming as streaming


def setup_logging(debug: bool = False) -> None:
    """Configure loguru output level and format.

    Args:
        debug: Enable DEBUG level output.
    """
    logger.remove()
    level = "DEBUG" if debug else "INFO"
    logger.add(
        sys.stderr,
        level=level,
        format="<level>{time:HH:mm:ss} {level:<5}</level> | {message}",
    )


def producer_config(client_id: str = "ccfraud-producer") -> dict:
    """Return confluent-kafka producer configuration."""
    return {
        "bootstrap.servers": streaming.BOOTSTRAP_SERVERS,
        "client.id": client_id,
        "acks": "all",
    }


def consumer_config(
    group_id: str,
    client_id: str = "ccfraud-consumer",
    auto_offset_reset: str = "earliest",
) -> dict:
    """Return confluent-kafka consumer configuration."""
    return {
        "bootstrap.servers": streaming.BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "client.id": client_id,
        "auto.offset.reset": auto_offset_reset,
        "enable.auto.commit": True,
    }


def serialize(obj: dict) -> bytes:
    """Serialize a dict to JSON bytes for Kafka."""
    return json.dumps(obj).encode("utf-8")


def deserialize(data: bytes) -> dict:
    """Deserialize JSON bytes from Kafka to a dict."""
    return json.loads(data.decode("utf-8"))
