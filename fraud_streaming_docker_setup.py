version: "3.8"

services:
  zookeeper:
    image: bitnami/zookeeper:latest
    ports:
      - "2181:2181"

  kafka:
    image: bitnami/kafka:latest
    environment:
      - KAFKA_BROKER_ID=1
      - KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper

  spark-train:
    build:
      context: .
      dockerfile: Dockerfile.spark
    environment:
      - OTHER_ENV_VARS_FOR_TRAIN_MODEL=...
    volumes:
      - ./data:/mnt/data

  spark-fraud:
    build:
      context: .
      dockerfile: Dockerfile.spark
    environment:
      - SNOWFLAKE_ACCOUNT=tukolak-dy70367
      - SNOWFLAKE_USER=esadmin
      - SNOWFLAKE_PASSWORD=esadmin
      - SNOWFLAKE_WAREHOUSE=FRAUD_DATA_WH
      - SNOWFLAKE_DATABASE=FRAUD_WAREHOUSE
      - SNOWFLAKE_SCHEMA=PUBLIC
    depends_on:
      - kafka
      - zookeeper
    volumes:
      - ./data:/mnt/data

# ملاحظة: لم تعد هناك حاجة لمجلد kafka_service منفصل، أي scripts داخل data/ ستعمل بشكل مباشر