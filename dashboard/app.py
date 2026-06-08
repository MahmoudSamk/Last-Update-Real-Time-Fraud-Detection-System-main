import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st
from streamlit_autorefresh import st_autorefresh

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_PREDICTIONS_TOPIC = os.getenv("KAFKA_TOPIC", "fraud_predictions")
DATA_FILE = Path(os.getenv("DATA_FILE", "/mnt/data/input data/synthetic_fraud_dataset.csv"))

st.set_page_config(page_title="Fraud Detection Dashboard", layout="wide")
st.title("Real-Time Fraud Detection Dashboard")

st_autorefresh(interval=5000, key="fraud_refresh")


# ── Kafka consumer — cached across Streamlit reruns ───────────────────────────
@st.cache_resource
def get_kafka_consumer():
    try:
        from kafka import KafkaConsumer

        return KafkaConsumer(
            KAFKA_PREDICTIONS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id="streamlit-dashboard",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=800,
        )
    except Exception:
        return None


def poll_new_predictions(consumer, max_messages=200):
    if consumer is None:
        return []
    try:
        messages = []
        for msg in consumer:
            messages.append(msg.value)
            if len(messages) >= max_messages:
                break
        return messages
    except Exception:
        return []


# ── Accumulate predictions in session state across refreshes ──────────────────
if "predictions" not in st.session_state:
    st.session_state.predictions = []

consumer = get_kafka_consumer()
new_preds = poll_new_predictions(consumer)
if new_preds:
    st.session_state.predictions.extend(new_preds)
    st.session_state.predictions = st.session_state.predictions[-2000:]

predictions = st.session_state.predictions

# ── Live metrics ──────────────────────────────────────────────────────────────
col1, col2, col3, col4 = st.columns(4)

if predictions:
    df_pred = pd.DataFrame(predictions)

    total = len(df_pred)
    fraud_count = int((df_pred["risk_level"] == "FRAUD").sum())
    warning_count = int((df_pred["risk_level"] == "WARNING").sum())
    safe_count = int((df_pred["risk_level"] == "SAFE").sum())

    col1.metric("Transactions Processed", f"{total:,}")
    col2.metric("FRAUD", f"{fraud_count:,}")
    col3.metric("WARNING", f"{warning_count:,}")
    col4.metric("SAFE", f"{safe_count:,}")

    st.divider()

    # Fraud alerts
    latest_fraud = df_pred[df_pred["risk_level"] == "FRAUD"].tail(5)
    if not latest_fraud.empty:
        st.error(f"FRAUD ALERT — {fraud_count} fraudulent transaction(s) detected")
        with st.expander("Latest fraud cases"):
            display = [
                c for c in
                ["transaction_id", "transaction_amount", "location",
                 "merchant_category", "fraud_score", "risk_level", "prediction_time"]
                if c in latest_fraud.columns
            ]
            st.dataframe(latest_fraud[display], use_container_width=True)
    elif warning_count > 0:
        st.warning(f"WARNING — {warning_count} suspicious transaction(s) require review")
    else:
        st.success("No fraud detected in the currently processed transactions")

    # Charts
    left, right = st.columns(2)

    with left:
        st.subheader("Risk Level Distribution")
        risk_counts = (
            df_pred["risk_level"]
            .value_counts()
            .reindex(["FRAUD", "WARNING", "SAFE"], fill_value=0)
        )
        st.bar_chart(risk_counts)

    with right:
        st.subheader("Fraud Score Ranges")
        bins = pd.cut(
            df_pred["fraud_score"],
            bins=[0, 35, 60, 100],
            labels=["SAFE (0–35)", "WARNING (35–60)", "FRAUD (60–100)"],
        )
        st.bar_chart(bins.value_counts())

    # Recent predictions table
    st.subheader("Recent Predictions (latest 50)")
    display_cols = [
        c for c in
        ["transaction_id", "user_id", "transaction_amount", "transaction_type",
         "location", "fraud_score", "risk_level", "prediction_time"]
        if c in df_pred.columns
    ]
    st.dataframe(
        df_pred[display_cols].tail(50).sort_index(ascending=False),
        use_container_width=True,
    )

else:
    col1.metric("Transactions Processed", "0")
    col2.metric("FRAUD", "0")
    col3.metric("WARNING", "0")
    col4.metric("SAFE", "0")
    st.divider()
    st.info(
        "Waiting for predictions from the `fraud_predictions` Kafka topic.\n\n"
        "Make sure `kafka_producer.py` and `predict_fraud_service.py` are running."
    )

# ── Historical CSV data (context panel) ───────────────────────────────────────
with st.expander("Historical data from CSV"):
    if DATA_FILE.exists():
        df_csv = pd.read_csv(DATA_FILE)
        fraud_col = next(
            (c for c in ("Fraud_Label", "is_fraud", "label") if c in df_csv.columns),
            None,
        )
        if fraud_col:
            total_hist = len(df_csv)
            fraud_hist = int((df_csv[fraud_col] == 1).sum())
            st.write(
                f"Total records: **{total_hist:,}** | "
                f"Fraud cases: **{fraud_hist:,}** ({fraud_hist / total_hist * 100:.1f}%)"
            )
        st.dataframe(df_csv.tail(50), use_container_width=True)
    else:
        st.warning(f"CSV not found: {DATA_FILE}")
