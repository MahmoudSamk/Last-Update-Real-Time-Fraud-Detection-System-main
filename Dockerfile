
FROM apache/airflow:2.6.3
USER root

RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list && \
    apt-get update && \
    apt-get install -y docker.io && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow

# docker compose down
# docker builder prune -a -f
# docker system prune -a -f
# docker compose build --no-cache
# docker compose up -d

# ServicePortAirflowUI:8082
# KafkaUI:8083
# SparkMasterUI:9090
# SparkWorkerUI:9091
# Kafka:9092
# Postgres:5433
# Redis:6379
# Zookeeper:2181