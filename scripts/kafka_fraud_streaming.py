# samak get data from kafka topic, apply feature engineering,
# load model and make predictions, write results back to kafka

## OUTPUT_TOPIC = "fraud_predictions"

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_json,
    struct,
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

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"

INPUT_TOPIC = "transactions"
OUTPUT_TOPIC = "fraud_predictions"

MODEL_PATH = "/opt/spark/models/fraud_detection_model_2"

CHECKPOINT_PATH = "/tmp/spark-checkpoints/fraud_predictions"

WARNING_THRESHOLD = 35.0
FRAUD_THRESHOLD = 60.0


# ==============================
# TRANSACTION JSON SCHEMA
# ==============================
# Removed from input:
# - IP_Address_Flag
# - Previous_Fraudulent_Activity
# - Risk_Score
#
# If Kafka JSON messages still contain these fields,
# Spark will ignore them because they are not in this schema.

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


def drop_unused_input_columns(df):
    """
    Drop leakage/unwanted columns if they exist.
    This is safe even if the columns are not present.
    """

    columns_to_drop = [
        "IP_Address_Flag",
        "Previous_Fraudulent_Activity",
        "Risk_Score",
    ]

    existing_columns_to_drop = [
        column_name
        for column_name in columns_to_drop
        if column_name in df.columns
    ]

    if existing_columns_to_drop:
        df = df.drop(*existing_columns_to_drop)

    return df


def add_feature_engineering(df):
    """
    IMPORTANT:
    These features must match the features used during training.
    """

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


def main():
    spark = (
        SparkSession.builder
        .appName("KafkaRealTimeFraudPrediction")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n==============================")
    print("1. LOADING SAVED MODEL")
    print("==============================")

    model = PipelineModel.load(MODEL_PATH)

    print("Model loaded from:", MODEL_PATH)

    print("\n==============================")
    print("2. READING FROM KAFKA")
    print("==============================")

    kafka_stream_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    raw_transactions_df = (
        kafka_stream_df
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), transaction_schema).alias("data"))
        .select("data.*")
    )

    # Extra safety:
    # Drop these columns if they appear for any reason.
    raw_transactions_df = drop_unused_input_columns(raw_transactions_df)

    print("\n==============================")
    print("3. APPLYING FEATURE ENGINEERING")
    print("==============================")

    transactions_df = add_feature_engineering(raw_transactions_df)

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

    transactions_df = transactions_df.dropna(subset=required_columns)

    print("\n==============================")
    print("4. APPLYING MODEL PREDICTION")
    print("==============================")

    predictions_df = model.transform(transactions_df)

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

    output_df = predictions_df.select(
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
    )

    kafka_output_df = output_df.select(
        col("transaction_id").cast("string").alias("key"),
        to_json(struct("*")).alias("value")
    )

    print("\n==============================")
    print("5. WRITING PREDICTIONS TO KAFKA")
    print("==============================")
    print("Input topic:", INPUT_TOPIC)
    print("Output topic:", OUTPUT_TOPIC)

    query = (
        kafka_output_df.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .outputMode("append")
        .start()
    )

    print("\nStreaming fraud detection started successfully.")
    print("Waiting for transactions...")

    query.awaitTermination()


if __name__ == "__main__":
    main()