"""
Fraud Detection — Streaming Pipeline DAG

Controls the real-time streaming pipeline:

  kafka_producer.py
      → Kafka topic: fraud_transactions  (raw transactions)
          → predict_fraud_service.py  (ML model, local Spark)
              → Kafka topic: fraud_predictions  (scored results)
                  → Streamlit Dashboard  (live charts)
                  → Azure Event Hubs bridge  (optional)

Trigger manually from Airflow UI: http://localhost:8082
Schedule: None (manual trigger)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# How long (seconds) to let the producer stream data before stopping
PRODUCER_STREAM_SECONDS = 120  # 2 minutes — adjust as needed

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

with DAG(
    dag_id="fraud_streaming_pipeline",
    description="Real-time: Kafka Producer → ML Prediction Service → fraud_predictions topic",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["fraud", "streaming", "kafka", "ml", "real-time"],
    doc_md=__doc__,
) as dag:

    # ─────────────────────────────────────────────
    # PHASE 1 — Health Checks
    # ─────────────────────────────────────────────

    check_kafka = BashOperator(
        task_id="check_kafka_healthy",
        bash_command="""
            echo "Checking Kafka connectivity..."
            MAX=12
            N=0
            until docker exec kafka kafka-topics \
                    --bootstrap-server kafka:9092 --list 2>/dev/null \
                    | grep -q fraud_transactions; do
                N=$((N+1))
                [ $N -ge $MAX ] && echo "ERROR: Kafka not ready" && exit 1
                echo "Waiting for Kafka... attempt $N/$MAX"
                sleep 10
            done
            echo "Kafka OK — topic fraud_transactions found"
        """,
        execution_timeout=timedelta(minutes=3),
    )

    check_predictions_topic = BashOperator(
        task_id="check_fraud_predictions_topic",
        bash_command="""
            docker exec kafka kafka-topics \
                --bootstrap-server kafka:9092 \
                --create --if-not-exists \
                --topic fraud_predictions \
                --partitions 1 --replication-factor 1 2>/dev/null || true
            docker exec kafka kafka-topics \
                --bootstrap-server kafka:9092 --list \
                | grep -q fraud_predictions \
                && echo "Topic fraud_predictions OK" \
                || (echo "ERROR: failed to create fraud_predictions topic" && exit 1)
        """,
        execution_timeout=timedelta(minutes=1),
    )

    check_predict_service = BashOperator(
        task_id="check_predict_fraud_service_running",
        bash_command="""
            docker ps --filter "name=predict-fraud-service" \
                      --filter "status=running" \
                      --format "{{.Names}}" \
                | grep -q predict-fraud-service \
                && echo "predict-fraud-service is RUNNING" \
                || (echo "WARNING: predict-fraud-service is not running — starting it..." && \
                    docker start predict-fraud-service && sleep 5)
        """,
        execution_timeout=timedelta(minutes=2),
    )

    # ─────────────────────────────────────────────
    # PHASE 2 — Start Kafka Producer
    # ─────────────────────────────────────────────

    start_producer = BashOperator(
        task_id="start_kafka_producer",
        bash_command="""
            echo "Starting Kafka producer (streams CSV → fraud_transactions)..."
            docker exec -d kafka-producer python /app/kafka_producer.py
            echo "Producer started — waiting 20s for initial messages..."
            sleep 20
            echo "Initial messages sent to Kafka"
        """,
        execution_timeout=timedelta(minutes=3),
    )

    # ─────────────────────────────────────────────
    # PHASE 3 — Verify Predictions are Flowing
    # ─────────────────────────────────────────────

    verify_predictions_flowing = BashOperator(
        task_id="verify_predictions_flowing",
        bash_command="""
            echo "Waiting for predict-fraud-service to produce predictions..."
            MAX=18
            N=0
            until docker exec kafka kafka-console-consumer \
                    --bootstrap-server kafka:9092 \
                    --topic fraud_predictions \
                    --from-beginning \
                    --max-messages 1 \
                    --timeout-ms 5000 2>/dev/null | grep -q transaction_id; do
                N=$((N+1))
                [ $N -ge $MAX ] && echo "WARNING: No predictions yet — service may still be loading model" && exit 0
                echo "No predictions yet... attempt $N/$MAX (ML model may be loading)"
                sleep 10
            done
            echo "Predictions are flowing into fraud_predictions topic"
        """,
        execution_timeout=timedelta(minutes=5),
    )

    # ─────────────────────────────────────────────
    # PHASE 4 — Let Pipeline Run
    # ─────────────────────────────────────────────

    run_streaming_window = BashOperator(
        task_id="run_streaming_window",
        bash_command=f"""
            echo "Streaming pipeline running for {PRODUCER_STREAM_SECONDS} seconds..."
            echo "  - kafka_producer.py     → fraud_transactions"
            echo "  - predict_fraud_service → fraud_predictions"
            echo "  - Streamlit dashboard   → http://localhost:8501"
            sleep {PRODUCER_STREAM_SECONDS}
            echo "Streaming window complete"
        """,
        execution_timeout=timedelta(minutes=int(PRODUCER_STREAM_SECONDS / 60) + 5),
    )

    # ─────────────────────────────────────────────
    # PHASE 5 — Stop Producer & Report
    # ─────────────────────────────────────────────

    stop_producer = BashOperator(
        task_id="stop_kafka_producer",
        bash_command="""
            docker exec kafka-producer pkill -f kafka_producer.py 2>/dev/null || true
            echo "Kafka producer stopped"
        """,
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=1),
    )

    streaming_report = BashOperator(
        task_id="streaming_pipeline_report",
        bash_command="""
            echo "======================================"
            echo "  Streaming Pipeline — Report"
            echo "======================================"
            echo "Messages in fraud_transactions (raw):"
            docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
                --broker-list kafka:9092 \
                --topic fraud_transactions 2>/dev/null || echo "  (unable to get count)"

            echo ""
            echo "Messages in fraud_predictions (scored):"
            docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
                --broker-list kafka:9092 \
                --topic fraud_predictions 2>/dev/null || echo "  (unable to get count)"

            echo ""
            echo "Sample predictions (last 3):"
            docker exec kafka kafka-console-consumer \
                --bootstrap-server kafka:9092 \
                --topic fraud_predictions \
                --from-beginning \
                --max-messages 3 \
                --timeout-ms 5000 2>/dev/null || echo "  (no predictions available)"
            echo "======================================"
        """,
        execution_timeout=timedelta(minutes=2),
    )

    # ─────────────────────────────────────────────
    # Task order
    # ─────────────────────────────────────────────
    [check_kafka, check_predictions_topic] >> check_predict_service
    check_predict_service >> start_producer
    start_producer >> verify_predictions_flowing
    verify_predictions_flowing >> run_streaming_window
    run_streaming_window >> stop_producer
    stop_producer >> streaming_report
