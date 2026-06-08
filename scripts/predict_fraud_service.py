# import os
# import json
# import time
# from datetime import datetime

# import joblib
# import numpy as np
# import pandas as pd
# from confluent_kafka import Consumer, Producer, KafkaException


# # ==============================
# # CONFIG
# # ==============================

# KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# INPUT_TOPIC = os.getenv("INPUT_TOPIC", "transactions")
# OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "fraud_predictions")

# MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/fraud_detection_model_2")

# WARNING_THRESHOLD = float(os.getenv("WARNING_THRESHOLD", "35.0"))
# FRAUD_THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "60.0"))

# GROUP_ID = os.getenv("GROUP_ID", "fraud-predictor-service")


# # ==============================
# # COLUMNS
# # ==============================

# UNUSED_COLUMNS = [
#     "IP_Address_Flag",
#     "Previous_Fraudulent_Activity",
#     "Risk_Score",
# ]

# REQUIRED_COLUMNS = [
#     "Transaction_ID",
#     "User_ID",
#     "Transaction_Amount",
#     "Transaction_Type",
#     "Timestamp",
#     "Account_Balance",
#     "Device_Type",
#     "Location",
#     "Merchant_Category",
#     "Daily_Transaction_Count",
#     "Avg_Transaction_Amount_7d",
#     "Failed_Transaction_Count_7d",
#     "Card_Type",
#     "Card_Age",
#     "Transaction_Distance",
#     "Authentication_Method",
#     "Is_Weekend",
# ]


# NUMERIC_COLUMNS = [
#     "Transaction_Amount",
#     "Account_Balance",
#     "Daily_Transaction_Count",
#     "Avg_Transaction_Amount_7d",
#     "Failed_Transaction_Count_7d",
#     "Card_Age",
#     "Transaction_Distance",
#     "Is_Weekend",
# ]


# def parse_timestamp(value):
#     if value is None:
#         return pd.NaT

#     possible_formats = [
#         "%m/%d/%Y %H:%M",
#         "%Y-%m-%d %H:%M:%S",
#         "%Y-%m-%dT%H:%M:%S",
#     ]

#     for fmt in possible_formats:
#         try:
#             return pd.to_datetime(datetime.strptime(str(value), fmt))
#         except Exception:
#             pass

#     try:
#         return pd.to_datetime(value)
#     except Exception:
#         return pd.NaT


# def prepare_transaction_features(transaction: dict) -> pd.DataFrame:
#     """
#     This replaces the Spark feature engineering logic.
#     It receives one JSON transaction and returns one pandas row.
#     """

#     for col in UNUSED_COLUMNS:
#         transaction.pop(col, None)

#     row = {}

#     for col in REQUIRED_COLUMNS:
#         row[col] = transaction.get(col)

#     df = pd.DataFrame([row])

#     for col in NUMERIC_COLUMNS:
#         df[col] = pd.to_numeric(df[col], errors="coerce")

#     df["event_timestamp"] = df["Timestamp"].apply(parse_timestamp)

#     df["transaction_hour"] = df["event_timestamp"].dt.hour.astype(float)
#     df["transaction_day_of_week"] = df["event_timestamp"].dt.dayofweek.astype(float) + 1.0
#     df["transaction_month"] = df["event_timestamp"].dt.month.astype(float)

#     df["amount_to_balance_ratio"] = (
#         df["Transaction_Amount"] / (df["Account_Balance"] + 1.0)
#     )

#     df["amount_vs_avg_7d"] = (
#         df["Transaction_Amount"] / (df["Avg_Transaction_Amount_7d"] + 1.0)
#     )

#     df["failed_txn_ratio"] = (
#         df["Failed_Transaction_Count_7d"] / (df["Daily_Transaction_Count"] + 1.0)
#     )

#     df["balance_after_transaction"] = (
#         df["Account_Balance"] - df["Transaction_Amount"]
#     )

#     df["is_night_transaction"] = np.where(
#         (df["transaction_hour"] >= 0) & (df["transaction_hour"] <= 5),
#         1.0,
#         0.0,
#     )

#     df["is_large_amount_vs_avg"] = np.where(
#         df["Transaction_Amount"] > (df["Avg_Transaction_Amount_7d"] * 2.0),
#         1.0,
#         0.0,
#     )

#     return df


# def get_fraud_score(model, features_df: pd.DataFrame):
#     """
#     Supports normal sklearn models/pipelines.
#     Best case: model has predict_proba().
#     """

#     if hasattr(model, "predict_proba"):
#         probability = model.predict_proba(features_df)[0][1]
#         prediction = int(probability >= 0.5)
#         fraud_score = round(float(probability * 100.0), 2)
#         return fraud_score, prediction

#     prediction = int(model.predict(features_df)[0])
#     fraud_score = 100.0 if prediction == 1 else 0.0
#     return fraud_score, prediction


# def get_risk_level(fraud_score: float) -> str:
#     if fraud_score >= FRAUD_THRESHOLD:
#         return "FRAUD"

#     if fraud_score >= WARNING_THRESHOLD:
#         return "WARNING"

#     return "SAFE"


# def delivery_report(err, msg):
#     if err is not None:
#         print(f"❌ Delivery failed: {err}")
#     else:
#         print(
#             f"✅ Sent prediction to topic={msg.topic()} "
#             f"partition={msg.partition()} offset={msg.offset()}"
#         )


# def main():
#     print("=" * 60)
#     print("PYTHON KAFKA FRAUD PREDICTOR SERVICE")
#     print("=" * 60)
#     print("Kafka:", KAFKA_BOOTSTRAP_SERVERS)
#     print("Input topic:", INPUT_TOPIC)
#     print("Output topic:", OUTPUT_TOPIC)
#     print("Model path:", MODEL_PATH)

#     print("\nLoading model...")
#     model = joblib.load(MODEL_PATH)
#     print("✅ Model loaded successfully")

#     consumer_conf = {
#         "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
#         "group.id": GROUP_ID,
#         "auto.offset.reset": "latest",
#         "enable.auto.commit": True,
#     }

#     producer_conf = {
#         "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
#     }

#     consumer = Consumer(consumer_conf)
#     producer = Producer(producer_conf)

#     consumer.subscribe([INPUT_TOPIC])

#     print("\n✅ Service started")
#     print("Waiting for transactions...\n")

#     try:
#         while True:
#             msg = consumer.poll(1.0)

#             if msg is None:
#                 continue

#             if msg.error():
#                 raise KafkaException(msg.error())

#             raw_value = msg.value().decode("utf-8")

#             try:
#                 transaction = json.loads(raw_value)
#             except Exception as e:
#                 print("❌ Invalid JSON:", raw_value)
#                 print("Error:", e)
#                 continue

#             try:
#                 features_df = prepare_transaction_features(transaction)

#                 if features_df.isnull().any(axis=None):
#                     print("⚠️ Skipped transaction because it has missing/invalid values")
#                     print(features_df.to_dict(orient="records")[0])
#                     continue

#                 fraud_score, model_prediction = get_fraud_score(model, features_df)
#                 risk_level = get_risk_level(fraud_score)

#                 output = {
#                     "transaction_id": transaction.get("Transaction_ID"),
#                     "user_id": transaction.get("User_ID"),
#                     "transaction_amount": transaction.get("Transaction_Amount"),
#                     "transaction_type": transaction.get("Transaction_Type"),
#                     "account_balance": transaction.get("Account_Balance"),
#                     "device_type": transaction.get("Device_Type"),
#                     "location": transaction.get("Location"),
#                     "merchant_category": transaction.get("Merchant_Category"),
#                     "fraud_score": fraud_score,
#                     "risk_level": risk_level,
#                     "model_prediction": model_prediction,
#                     "prediction_time": datetime.utcnow().isoformat(),
#                 }

#                 key = str(output["transaction_id"])

#                 producer.produce(
#                     OUTPUT_TOPIC,
#                     key=key,
#                     value=json.dumps(output),
#                     callback=delivery_report,
#                 )

#                 producer.poll(0)

#                 print("Processed:", output)

#             except Exception as e:
#                 print("❌ Prediction error")
#                 print("Transaction:", transaction)
#                 print("Error:", e)

#     except KeyboardInterrupt:
#         print("\nStopping service...")

#     finally:
#         consumer.close()
#         producer.flush()
#         print("Service stopped")


# if __name__ == "__main__":
#     main()



import os
import json
from datetime import datetime

from kafka import KafkaConsumer, KafkaProducer

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    hour,
    dayofweek,
    month,
    when,
    lit,
    round as spark_round,
    current_timestamp,
    coalesce,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array


# ==============================
# CONFIG
# ==============================

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

INPUT_TOPIC = os.getenv("INPUT_TOPIC", "fraud_transactions")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "fraud_predictions")

# IMPORTANT:
# This path is correct for your folder:
# data/models/fraud_detection_model_2
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/fraud_detection_model_2")

WARNING_THRESHOLD = float(os.getenv("WARNING_THRESHOLD", "35.0"))
FRAUD_THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "60.0"))

GROUP_ID = os.getenv("GROUP_ID", "fraud-predictor-service")


# ==============================
# TRANSACTION SCHEMA
# ==============================

transaction_schema = StructType([
    StructField("Transaction_ID", StringType(), True),
    StructField("User_ID", StringType(), True),

    StructField("Transaction_Amount", DoubleType(), True),
    StructField("Transaction_Type", StringType(), True),
    StructField("Timestamp", StringType(), True),

    StructField("Account_Balance", DoubleType(), True),
    StructField("Device_Type", StringType(), True),
    StructField("Location", StringType(), True),
    StructField("Merchant_Category", StringType(), True),

    StructField("Daily_Transaction_Count", IntegerType(), True),
    StructField("Avg_Transaction_Amount_7d", DoubleType(), True),
    StructField("Failed_Transaction_Count_7d", IntegerType(), True),

    StructField("Card_Type", StringType(), True),
    StructField("Card_Age", IntegerType(), True),
    StructField("Transaction_Distance", DoubleType(), True),
    StructField("Authentication_Method", StringType(), True),

    StructField("Is_Weekend", IntegerType(), True),
])


# ==============================
# FUNCTIONS
# ==============================

def drop_unused_input_columns(df):
    columns_to_drop = [
        "IP_Address_Flag",
        "Previous_Fraudulent_Activity",
        "Risk_Score",
    ]

    existing_columns = [
        column_name
        for column_name in columns_to_drop
        if column_name in df.columns
    ]

    if existing_columns:
        df = df.drop(*existing_columns)

    return df


def add_feature_engineering(df):
    df = df.withColumn(
        "event_timestamp",
        coalesce(
            to_timestamp(col("Timestamp"), "M/d/yyyy H:mm"),
            to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss"),
            to_timestamp(col("Timestamp"), "yyyy-MM-dd'T'HH:mm:ss"),
            to_timestamp(col("Timestamp"))
        )
    )

    df = df.withColumn("transaction_hour", hour(col("event_timestamp")))
    df = df.withColumn("transaction_day_of_week", dayofweek(col("event_timestamp")))
    df = df.withColumn("transaction_month", month(col("event_timestamp")))

    numeric_columns = [
        "Transaction_Amount",
        "Account_Balance",
        "Daily_Transaction_Count",
        "Avg_Transaction_Amount_7d",
        "Failed_Transaction_Count_7d",
        "Card_Age",
        "Transaction_Distance",
        "Is_Weekend",
        "transaction_hour",
        "transaction_day_of_week",
        "transaction_month",
    ]

    for column_name in numeric_columns:
        df = df.withColumn(column_name, col(column_name).cast("double"))

    df = df.withColumn(
        "amount_to_balance_ratio",
        col("Transaction_Amount") / (col("Account_Balance") + lit(1.0))
    )

    df = df.withColumn(
        "amount_vs_avg_7d",
        col("Transaction_Amount") / (col("Avg_Transaction_Amount_7d") + lit(1.0))
    )

    df = df.withColumn(
        "failed_txn_ratio",
        col("Failed_Transaction_Count_7d") / (col("Daily_Transaction_Count") + lit(1.0))
    )

    df = df.withColumn(
        "balance_after_transaction",
        col("Account_Balance") - col("Transaction_Amount")
    )

    df = df.withColumn(
        "is_night_transaction",
        when(
            (col("transaction_hour") >= 0) & (col("transaction_hour") <= 5),
            lit(1.0)
        ).otherwise(lit(0.0))
    )

    df = df.withColumn(
        "is_large_amount_vs_avg",
        when(
            col("Transaction_Amount") > (col("Avg_Transaction_Amount_7d") * lit(2.0)),
            lit(1.0)
        ).otherwise(lit(0.0))
    )

    return df


def get_risk_level(fraud_score):
    if fraud_score >= FRAUD_THRESHOLD:
        return "FRAUD"

    if fraud_score >= WARNING_THRESHOLD:
        return "WARNING"

    return "SAFE"


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Failed to send message: {err}")
    else:
        print(
            f"✅ Sent to topic={msg.topic()} "
            f"partition={msg.partition()} offset={msg.offset()}"
        )


def clean_transaction(transaction):
    transaction.pop("IP_Address_Flag", None)
    transaction.pop("Previous_Fraudulent_Activity", None)
    transaction.pop("Risk_Score", None)
    return transaction


def predict_one_transaction(spark, model, transaction):
    transaction = clean_transaction(transaction)

    input_df = spark.createDataFrame([transaction], schema=transaction_schema)

    input_df = drop_unused_input_columns(input_df)

    input_df = add_feature_engineering(input_df)

    required_columns = [
        "Transaction_ID",
        "Transaction_Amount",
        "Transaction_Type",
        "Account_Balance",
        "Device_Type",
        "Location",
        "Merchant_Category",
        "Daily_Transaction_Count",
        "Avg_Transaction_Amount_7d",
        "Failed_Transaction_Count_7d",
        "Card_Type",
        "Card_Age",
        "Transaction_Distance",
        "Authentication_Method",
        "Is_Weekend",
        "event_timestamp",
    ]

    input_df = input_df.dropna(subset=required_columns)

    if input_df.count() == 0:
        raise ValueError("Transaction has missing or invalid required values.")

    predictions_df = model.transform(input_df)

    predictions_df = predictions_df.withColumn(
        "fraud_probability",
        vector_to_array(col("probability"))[1]
    )

    predictions_df = predictions_df.withColumn(
        "fraud_score",
        spark_round(col("fraud_probability") * lit(100.0), 2)
    )

    predictions_df = predictions_df.withColumn(
        "risk_level",
        when(col("fraud_score") >= lit(FRAUD_THRESHOLD), lit("FRAUD"))
        .when(col("fraud_score") >= lit(WARNING_THRESHOLD), lit("WARNING"))
        .otherwise(lit("SAFE"))
    )

    predictions_df = predictions_df.withColumn(
        "prediction_time",
        current_timestamp()
    )

    row = predictions_df.select(
        col("Transaction_ID").alias("transaction_id"),
        col("User_ID").alias("user_id"),
        col("Transaction_Amount").alias("transaction_amount"),
        col("Transaction_Type").alias("transaction_type"),
        col("Account_Balance").alias("account_balance"),
        col("Device_Type").alias("device_type"),
        col("Location").alias("location"),
        col("Merchant_Category").alias("merchant_category"),
        col("fraud_score"),
        col("risk_level"),
        col("prediction").alias("model_prediction"),
        col("prediction_time"),
    ).collect()[0]

    output = {
        "transaction_id": row["transaction_id"],
        "user_id": row["user_id"],
        "transaction_amount": row["transaction_amount"],
        "transaction_type": row["transaction_type"],
        "account_balance": row["account_balance"],
        "device_type": row["device_type"],
        "location": row["location"],
        "merchant_category": row["merchant_category"],
        "fraud_score": float(row["fraud_score"]),
        "risk_level": row["risk_level"],
        "model_prediction": float(row["model_prediction"]),
        "prediction_time": row["prediction_time"].isoformat()
        if row["prediction_time"] is not None
        else datetime.utcnow().isoformat(),
    }

    return output


def main():
    print("=" * 60)
    print("PYTHON KAFKA FRAUD PREDICTOR SERVICE")
    print("=" * 60)

    print("Kafka bootstrap servers:", KAFKA_BOOTSTRAP_SERVERS)
    print("Input topic:", INPUT_TOPIC)
    print("Output topic:", OUTPUT_TOPIC)
    print("Model path:", MODEL_PATH)

    print("\nStarting local Spark session...")

    spark = (
        SparkSession.builder
        .appName("PythonKafkaFraudPredictor")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.default.parallelism", "1")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("✅ Spark session started")

    print("\nLoading Spark ML model...")
    model = PipelineModel.load(MODEL_PATH)
    print("✅ Model loaded successfully from:", MODEL_PATH)

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: value.decode("utf-8"),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    print("\n✅ Fraud predictor service started")
    print("Waiting for transactions...\n")

    try:
        for msg in consumer:
            raw_value = msg.value
            try:
                transaction = json.loads(raw_value)
            except Exception as e:
                print("❌ Invalid JSON message")
                print("Raw value:", raw_value)
                print("Error:", e)
                continue

            try:
                output = predict_one_transaction(
                    spark=spark,
                    model=model,
                    transaction=transaction,
                )

                key = str(output["transaction_id"])

                producer.send(
                    OUTPUT_TOPIC,
                    key=key,
                    value=output,
                )

                producer.flush()

                print("✅ Processed transaction:")
                print(json.dumps(output, indent=2))

            except Exception as e:
                print("❌ Prediction error")
                print("Transaction:", transaction)
                print("Error:", e)

    except KeyboardInterrupt:
        print("\nStopping service...")

    finally:
        consumer.close()
        producer.flush()
        spark.stop()
        print("✅ Service stopped")


if __name__ == "__main__":
    main()
