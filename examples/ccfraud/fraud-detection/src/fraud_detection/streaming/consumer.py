"""Thread-safe Kafka consumer for Streamlit integration.

Runs a Kafka consumer in a background thread and buffers messages on a
``queue.Queue`` so the Streamlit main thread can read them without blocking.

Usage:
    consumer = BackgroundConsumer("ccfraud.predictions", "streamlit-group")
    consumer.start()
    messages = consumer.get_messages()  # non-blocking, returns list[dict]
    consumer.stop()
"""

from __future__ import annotations

import queue
import threading

import confluent_kafka as ck
from loguru import logger

import fraud_detection.streaming.config as cfg


class BackgroundConsumer:
    """Kafka consumer that runs in a background thread."""

    def __init__(
        self,
        topic: str,
        group_id: str,
        max_buffer: int = 10_000,
    ) -> None:
        self._topic = topic
        self._group_id = group_id
        self._queue: queue.Queue[dict] = queue.Queue(maxsize=max_buffer)
        self._thread: threading.Thread | None = None
        self._running = False

    @property
    def is_running(self) -> bool:
        return self._running and self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        """Start the background consumer thread."""
        if self.is_running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._consume_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop the background consumer thread."""
        self._running = False
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def get_messages(self, max_messages: int = 100) -> list[dict]:
        """Drain up to max_messages from the buffer (non-blocking)."""
        messages = []
        for _ in range(max_messages):
            try:
                messages.append(self._queue.get_nowait())
            except queue.Empty:
                break
        return messages

    def _consume_loop(self) -> None:
        """Internal consumer loop (runs in background thread)."""
        consumer = ck.Consumer(
            cfg.consumer_config(
                group_id=self._group_id,
                client_id="ccfraud-streamlit-consumer",
                auto_offset_reset="latest",
            )
        )
        consumer.subscribe([self._topic])

        try:
            while self._running:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == ck.KafkaError._PARTITION_EOF:
                        continue
                    logger.debug("Consumer error: {}", msg.error())
                    continue

                try:
                    data = cfg.deserialize(msg.value())
                    self._queue.put_nowait(data)
                    logger.debug("Buffered message from partition {} offset {}",
                                 msg.partition(), msg.offset())
                except queue.Full:
                    # Drop oldest message to make room
                    try:
                        self._queue.get_nowait()
                    except queue.Empty:
                        pass
                    self._queue.put_nowait(data)
                    logger.debug("Buffer full — dropped oldest message")
                except Exception:
                    logger.opt(exception=True).debug("Failed to deserialize message")
                    continue
        finally:
            consumer.close()
