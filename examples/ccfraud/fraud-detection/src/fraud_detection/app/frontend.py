"""Streamlit dashboard for real-time fraud prediction monitoring.

Consumes predictions from the ``ccfraud.predictions`` Kafka topic via a
background consumer thread and displays them in real-time. Includes controls
to launch the transaction producer as a subprocess.

Usage:
    streamlit run src/fraud_detection/app/frontend.py
"""

from __future__ import annotations

import subprocess
import sys
from datetime import timedelta

import pandas as pd
import streamlit as slt

import fraud_detection.streaming as streaming
import fraud_detection.streaming.consumer as consumer

# ---- Session state keys ----

_CONSUMER_KEY = "bg_consumer"
_PREDICTIONS_KEY = "predictions"
_PRODUCER_PROC_KEY = "producer_proc"


def _init_state() -> None:
    """Initialize session state on first run."""
    if _PREDICTIONS_KEY not in slt.session_state:
        slt.session_state[_PREDICTIONS_KEY] = []


def _ensure_consumer() -> consumer.BackgroundConsumer:
    """Get or create the background Kafka consumer."""
    if _CONSUMER_KEY not in slt.session_state or not slt.session_state[_CONSUMER_KEY].is_running:
        bg = consumer.BackgroundConsumer(
            topic=streaming.PREDICTIONS_TOPIC,
            group_id="ccfraud-streamlit-dashboard",
        )
        bg.start()
        slt.session_state[_CONSUMER_KEY] = bg
    return slt.session_state[_CONSUMER_KEY]


def _start_producer(
    num_transactions: int,
    fraud_rate: float,
    tps: float,
    seed: int,
) -> None:
    """Launch the transaction producer as a subprocess."""
    cmd = [
        sys.executable, "-m", "fraud_detection.streaming.producer",
        "--tps", str(tps),
        "--fraud-rate", str(fraud_rate),
        "--count", str(num_transactions),
        "--seed", str(seed),
    ]
    proc = subprocess.Popen(cmd)
    slt.session_state[_PRODUCER_PROC_KEY] = proc


def _is_producer_running() -> bool:
    """Check if the producer subprocess is still alive."""
    proc = slt.session_state.get(_PRODUCER_PROC_KEY)
    if proc is None:
        return False
    return proc.poll() is None


@slt.fragment(run_every=timedelta(seconds=1))
def _live_predictions() -> None:
    """Auto-refreshing fragment that polls Kafka and renders predictions."""
    bg = slt.session_state.get(_CONSUMER_KEY)
    if bg is None:
        return

    new_messages = bg.get_messages(max_messages=200)
    if new_messages:
        slt.session_state[_PREDICTIONS_KEY].extend(new_messages)

    predictions = slt.session_state[_PREDICTIONS_KEY]

    # ---- Summary metrics ----
    slt.header("Summary")
    total = len(predictions)
    fraud_count = sum(1 for p in predictions if p.get("is_fraud_predicted"))
    legit_count = total - fraud_count
    fraud_pct = (fraud_count / total * 100) if total > 0 else 0.0

    col1, col2, col3, col4 = slt.columns(4)
    col1.metric("Total Predictions", f"{total:,}")
    col2.metric("Fraud Detected", f"{fraud_count:,}")
    col3.metric("Legitimate", f"{legit_count:,}")
    col4.metric("Fraud Rate", f"{fraud_pct:.1f}%")

    # ---- Transaction details table ----
    slt.header("Transaction Details")

    if not predictions:
        slt.info("No predictions yet. Start the producer or click 'Generate & Stream'.")
    else:
        df = pd.DataFrame(predictions)

        # Reorder columns for display
        display_cols = [
            "t_id", "cc_num", "amount", "datetime", "merchant_id",
            "fraud_probability", "is_fraud_predicted", "is_fraud_actual",
            "features_found",
        ]
        display_cols = [c for c in display_cols if c in df.columns]
        df = df[display_cols]

        # Highlight fraud rows
        def _highlight_fraud(row):
            if row.get("is_fraud_predicted"):
                return ["background-color: #ffcccc"] * len(row)
            return [""] * len(row)

        slt.dataframe(
            df.style.apply(_highlight_fraud, axis=1),
            use_container_width=True,
            height=400,
        )

        # ---- Suspected fraud sub-table ----
        fraud_df = df[df["is_fraud_predicted"] == True]  # noqa: E712
        if not fraud_df.empty:
            slt.subheader(f"Suspected Fraud ({len(fraud_df)})")
            slt.dataframe(fraud_df, use_container_width=True, height=250)


def main() -> None:
    """Render the Streamlit fraud detection dashboard."""
    slt.set_page_config(
        page_title="Credit Card Fraud Detection",
        page_icon="",
        layout="wide",
    )
    _init_state()

    slt.title("Credit Card Fraud Detection")
    slt.markdown("Real-time streaming fraud prediction via Kafka + Strata online store.")

    # ---- Sidebar: status and controls ----
    with slt.sidebar:
        slt.header("Kafka Status")
        bg = _ensure_consumer()
        if bg.is_running:
            slt.success("Consumer: Connected")
        else:
            slt.error("Consumer: Disconnected")

        slt.text(f"Transactions topic: {streaming.TRANSACTIONS_TOPIC}")
        slt.text(f"Predictions topic:  {streaming.PREDICTIONS_TOPIC}")

        slt.divider()
        slt.header("Producer Controls")

        num_transactions = slt.number_input(
            "Number of transactions", min_value=10, max_value=100_000,
            value=200, step=50,
        )
        fraud_rate = slt.slider(
            "Fraud rate", min_value=0.0, max_value=0.5, value=0.05, step=0.01,
        )
        tps = slt.slider(
            "Transactions per second", min_value=0.5, max_value=50.0,
            value=5.0, step=0.5,
        )
        seed = slt.number_input("Random seed", min_value=0, value=42)

        producer_running = _is_producer_running()

        if producer_running:
            slt.info("Producer is running...")

        generate_btn = slt.button(
            "Generate & Stream",
            disabled=producer_running,
            type="primary",
        )

        if generate_btn and not producer_running:
            _start_producer(num_transactions, fraud_rate, tps, seed)
            slt.rerun()

    # ---- Live data (auto-refreshes every second) ----
    _live_predictions()


if __name__ == "__main__":
    main()
