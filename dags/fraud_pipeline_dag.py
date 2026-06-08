"""
Fraud Detection — Batch Processing Pipeline DAG

Reads transactions from Kafka and writes a full Star Schema
to both Snowflake (cloud) and PostgreSQL (local) using Spark Structured Streaming
with a fixed processing window.

Pipeline:
  Kafka topic: fraud_transactions
      → Spark Structured Streaming (feature engineering + risk scoring)
          → Snowflake  FRAUD_WAREHOUSE.PUBLIC.*
          → PostgreSQL fraud_dw.dw.*

Star Schema written:
  dim_customer, dim_product, dim_payment,
  dim_device, dim_location, dim_time,
  fact_transactions

Prerequisites:
  - docker-compose up -d
  - .env file with Snowflake credentials
  - Kafka producer must have sent data first (run fraud_streaming_pipeline DAG)

Trigger: Manual (or schedule @daily)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_MASTER_URL = "spark://spark-master:7077"

# Processing window for each Spark streaming job (seconds)
SPARK_WINDOW_SECONDS = 300  # 5 minutes

SNOWFLAKE_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4,"
    "net.snowflake:snowflake-jdbc:3.16.1,"
    "net.snowflake:spark-snowflake_2.12:2.16.0-spark_3.4"
)
POSTGRES_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4,"
    "org.postgresql:postgresql:42.7.3"
)

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

with DAG(
    dag_id="fraud_batch_pipeline",
    description="Kafka → Spark → Snowflake & PostgreSQL (Star Schema batch window)",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["fraud", "batch", "spark", "snowflake", "postgres", "etl"],
    doc_md=__doc__,
) as dag:

    # ─────────────────────────────────────────────
    # PHASE 1 — Health Checks
    # ─────────────────────────────────────────────

    check_kafka = BashOperator(
        task_id="check_kafka_healthy",
        bash_command="""
            MAX=12
            N=0
            until docker exec kafka kafka-topics \
                    --bootstrap-server kafka:9092 --list 2>/dev/null \
                    | grep -q fraud_transactions; do
                N=$((N+1))
                [ $N -ge $MAX ] && echo "ERROR: Kafka not ready" && exit 1
                echo "Waiting for Kafka... $N/$MAX"
                sleep 10
            done
            echo "Kafka OK"
        """,
        execution_timeout=timedelta(minutes=3),
    )

    check_spark = BashOperator(
        task_id="check_spark_master_healthy",
        bash_command="""
            docker exec spark-master \
                /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
                --version 2>/dev/null || true
            docker ps --filter "name=spark-master" --filter "status=running" \
                --format "{{.Names}}" | grep -q spark-master \
                && echo "Spark Master is running" \
                || (echo "ERROR: spark-master container not running" && exit 1)
            docker ps --filter "name=spark-worker" --filter "status=running" \
                --format "{{.Names}}" | grep -q spark-worker \
                && echo "Spark Worker is running" \
                || (echo "ERROR: spark-worker container not running" && exit 1)
        """,
        execution_timeout=timedelta(minutes=1),
    )

    check_postgres = BashOperator(
        task_id="check_postgres_healthy",
        bash_command="""
            docker exec postgres pg_isready -U postgres \
                && echo "PostgreSQL is ready" \
                || (echo "ERROR: PostgreSQL not ready" && exit 1)
        """,
        execution_timeout=timedelta(minutes=1),
    )

    # ─────────────────────────────────────────────
    # PHASE 2 — Setup Data Warehouse Schema
    # ─────────────────────────────────────────────

    setup_postgres = BashOperator(
        task_id="setup_postgres_fraud_dw",
        bash_command="""
            echo "Creating fraud_dw database..."
            docker exec postgres psql -U postgres \
                -c "SELECT 1 FROM pg_database WHERE datname='fraud_dw'" \
                | grep -q 1 || \
            docker exec postgres psql -U postgres -c "CREATE DATABASE fraud_dw;"

            echo "Creating dw schema..."
            docker exec postgres psql -U postgres -d fraud_dw \
                -c "CREATE SCHEMA IF NOT EXISTS dw;"

            echo "PostgreSQL fraud_dw.dw ready"
        """,
        execution_timeout=timedelta(minutes=2),
    )

    # ─────────────────────────────────────────────
    # PHASE 3 — Feed Data into Kafka
    # ─────────────────────────────────────────────

    start_producer = BashOperator(
        task_id="start_kafka_producer",
        bash_command="""
            echo "Starting Kafka producer..."
            docker exec -d kafka-producer python /app/kafka_producer.py
            echo "Producer started — waiting 30s for messages to accumulate in Kafka..."
            sleep 30
            echo "Ready for Spark to consume"
        """,
        execution_timeout=timedelta(minutes=3),
    )

    verify_kafka_has_data = BashOperator(
        task_id="verify_kafka_has_data",
        bash_command="""
            echo "Checking Kafka topic has messages..."
            docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
                --broker-list kafka:9092 \
                --topic fraud_transactions 2>/dev/null \
                && echo "Kafka has data — ready for Spark"
        """,
        execution_timeout=timedelta(minutes=1),
    )

    # ─────────────────────────────────────────────
    # PHASE 4a — Spark → Snowflake
    # ─────────────────────────────────────────────

    spark_to_snowflake = BashOperator(
        task_id="spark_stream_to_snowflake",
        bash_command=f"""
            echo "=== Spark → Snowflake (window: {SPARK_WINDOW_SECONDS}s) ==="
            docker exec spark-master bash -c "
                timeout {SPARK_WINDOW_SECONDS} \
                /opt/spark/bin/spark-submit \
                    --master {SPARK_MASTER_URL} \
                    --conf spark.jars.ivy=/home/spark/.ivy2 \
                    --conf spark.driver.memory=1g \
                    --conf spark.executor.memory=1g \
                    --conf spark.sql.shuffle.partitions=2 \
                    --packages '{SNOWFLAKE_PACKAGES}' \
                    /opt/spark/scripts/spark_read_kafka_stream_snowflek.py
                EXIT=\\$?
                [ \\$EXIT -eq 124 ] && echo 'Snowflake window done ({SPARK_WINDOW_SECONDS}s)' && exit 0
                exit \\$EXIT
            "
            echo "Snowflake task complete"
        """,
        execution_timeout=timedelta(minutes=15),
    )

    # ─────────────────────────────────────────────
    # PHASE 4b — Spark → PostgreSQL
    # ─────────────────────────────────────────────

    spark_to_postgres = BashOperator(
        task_id="spark_stream_to_postgres",
        bash_command=f"""
            echo "=== Spark → PostgreSQL (window: {SPARK_WINDOW_SECONDS}s) ==="
            docker exec spark-master bash -c "
                timeout {SPARK_WINDOW_SECONDS} \
                /opt/spark/bin/spark-submit \
                    --master {SPARK_MASTER_URL} \
                    --conf spark.jars.ivy=/home/spark/.ivy2 \
                    --conf spark.driver.memory=1g \
                    --conf spark.executor.memory=1g \
                    --conf spark.sql.shuffle.partitions=2 \
                    --packages '{POSTGRES_PACKAGES}' \
                    /opt/spark/scripts/spark_to_postgres.py
                EXIT=\\$?
                [ \\$EXIT -eq 124 ] && echo 'PostgreSQL window done ({SPARK_WINDOW_SECONDS}s)' && exit 0
                exit \\$EXIT
            "
            echo "PostgreSQL task complete"
        """,
        execution_timeout=timedelta(minutes=15),
    )

    # ─────────────────────────────────────────────
    # PHASE 5 — Stop Producer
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

    # ─────────────────────────────────────────────
    # PHASE 6 — Validate PostgreSQL Output
    # ─────────────────────────────────────────────

    validate_postgres = BashOperator(
        task_id="validate_postgres_output",
        bash_command="""
            echo "============================================"
            echo "  Batch Pipeline — PostgreSQL Validation"
            echo "============================================"

            echo "--- fact_transactions ---"
            docker exec postgres psql -U postgres -d fraud_dw -c "
                SELECT
                    COUNT(*)                                         AS total_rows,
                    SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END)  AS fraud_count,
                    ROUND(AVG(fraud_risk_score)::numeric, 4)        AS avg_risk_score
                FROM dw.fact_transactions;
            " 2>/dev/null || echo "Table not yet created (no data processed)"

            echo ""
            echo "--- risk_level breakdown ---"
            docker exec postgres psql -U postgres -d fraud_dw -c "
                SELECT risk_level, COUNT(*) AS count
                FROM dw.fact_transactions
                GROUP BY risk_level
                ORDER BY count DESC;
            " 2>/dev/null || true

            echo ""
            echo "--- dimension tables ---"
            docker exec postgres psql -U postgres -d fraud_dw -c "
                SELECT
                    (SELECT COUNT(*) FROM dw.dim_customer)  AS customers,
                    (SELECT COUNT(*) FROM dw.dim_product)   AS products,
                    (SELECT COUNT(*) FROM dw.dim_payment)   AS payments,
                    (SELECT COUNT(*) FROM dw.dim_device)    AS devices,
                    (SELECT COUNT(*) FROM dw.dim_location)  AS locations,
                    (SELECT COUNT(*) FROM dw.dim_time)      AS time_records;
            " 2>/dev/null || true

            echo "============================================"
        """,
        execution_timeout=timedelta(minutes=2),
    )

    # ─────────────────────────────────────────────
    # Task dependencies
    # ─────────────────────────────────────────────

    # All health checks run in parallel
    [check_kafka, check_spark, check_postgres] >> setup_postgres

    # Setup → Feed data → Verify
    setup_postgres >> start_producer >> verify_kafka_has_data

    # Spark jobs run sequentially (avoid IVY cache conflicts)
    verify_kafka_has_data >> spark_to_snowflake >> spark_to_postgres

    # Cleanup and validate
    spark_to_postgres >> stop_producer >> validate_postgres
