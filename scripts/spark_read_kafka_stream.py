from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    to_date,
    hour,
    dayofweek,
    month,
    when,
    monotonically_increasing_id
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)
import os

# =====================================================
# Spark Session
# =====================================================

spark = SparkSession.builder \
    .appName("Fraud Detection Streaming Warehouse") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# Kafka Config
# =====================================================

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fraud_transactions")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

OUTPUT_PATH = os.getenv("OUTPUT_PATH", "/mnt/data/output_data/warehouse")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/mnt/data/checkpoints/fraud_warehouse")

# =====================================================
# Schema
# =====================================================

schema = StructType([
    StructField("Transaction_ID", StringType(), True),
    StructField("User_ID", StringType(), True),
    StructField("Transaction_Amount", DoubleType(), True),
    StructField("Transaction_Type", StringType(), True),
    StructField("Timestamp", StringType(), True),
    StructField("Merchant_Category", StringType(), True),
    StructField("Account_Balance", DoubleType(), True),

    StructField("Device_Type", StringType(), True),
    StructField("Location", StringType(), True),

    StructField("IP_Address_Flag", IntegerType(), True),
    StructField("Previous_Fraudulent_Activity", IntegerType(), True),

    StructField("Daily_Transaction_Count", IntegerType(), True),
    StructField("Avg_Transaction_Amount_7d", DoubleType(), True),
    StructField("Failed_Transaction_Count_7d", IntegerType(), True),

    StructField("Card_Type", StringType(), True),
    StructField("Card_Age", IntegerType(), True),
    StructField("Transaction_Distance", DoubleType(), True),

    StructField("Authentication_Method", StringType(), True),
    StructField("Risk_Score", DoubleType(), True),

    StructField("Is_Weekend", IntegerType(), True),

    StructField("Fraud_Label", IntegerType(), True)
])

# =====================================================
# Read From Kafka
# =====================================================

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

json_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_value")

transactions_df = json_df.select(
    from_json(col("json_value"), schema).alias("data")
).select("data.*")

# =====================================================
# Feature Engineering
# =====================================================

featured_df = transactions_df \
    .withColumn("event_timestamp", to_timestamp(col("Timestamp"))) \
    .withColumn("transaction_date", to_date(col("event_timestamp"))) \
    .withColumn("transaction_hour", hour(col("event_timestamp"))) \
    .withColumn("transaction_day_of_week", dayofweek(col("event_timestamp"))) \
    .withColumn("transaction_month", month(col("event_timestamp"))) \
    .withColumn(
        "high_amount_flag",
        when(col("Transaction_Amount") > 1000, 1).otherwise(0)
    ) \
    .withColumn(
        "is_night",
        when(
            (col("transaction_hour") >= 1) &
            (col("transaction_hour") <= 5),
            1
        ).otherwise(0)
    ) \
    .withColumn(
        "high_login_attempts",
        when(col("Failed_Transaction_Count_7d") > 3, 1).otherwise(0)
    ) \
    .withColumn(
        "new_account",
        when(col("Card_Age") < 30, 1).otherwise(0)
    ) \
    .withColumn(
        "balance_ratio",
        when(
            col("Account_Balance") > 0,
            col("Transaction_Amount") / col("Account_Balance")
        ).otherwise(0)
    ) \
    .withColumn(
        "fraud_risk_score",
        (
            col("high_amount_flag") * 0.20 +
            col("is_night") * 0.15 +
            col("high_login_attempts") * 0.25 +
            col("new_account") * 0.10 +
            when(col("balance_ratio") > 0.7, 1).otherwise(0) * 0.30
        )
    ) \
    .withColumn(
        "risk_level",
        when(col("fraud_risk_score") >= 0.70, "High")
        .when(col("fraud_risk_score") >= 0.40, "Medium")
        .otherwise("Low")
    )

# =====================================================
# Warehouse Writer
# =====================================================

def write_warehouse_tables(batch_df, batch_id):

    if batch_df.rdd.isEmpty():
        return

    # =================================================
    # Dimension Tables
    # =================================================

    dim_customer = batch_df.select(
        col("User_ID").alias("customer_id"),
        col("Account_Balance").alias("account_balance"),
        col("Card_Age").alias("card_age"),
        col("Previous_Fraudulent_Activity").alias("previous_fraudulent_activity")
    ).dropDuplicates(["customer_id"])

    dim_product = batch_df.select(
        col("Merchant_Category").alias("product_category")
    ).dropDuplicates() \
     .withColumn("product_id", monotonically_increasing_id())

    dim_payment = batch_df.select(
        col("Authentication_Method").alias("payment_method"),
        col("Transaction_Type").alias("transaction_type"),
        col("Card_Type").alias("card_type")
    ).dropDuplicates() \
     .withColumn("payment_id", monotonically_increasing_id())

    dim_device = batch_df.select(
        col("Device_Type").alias("device_used"),
        col("IP_Address_Flag").alias("ip_address_flag")
    ).dropDuplicates() \
     .withColumn("device_id", monotonically_increasing_id())

    dim_location = batch_df.select(
        col("Location").alias("customer_location")
    ).dropDuplicates() \
     .withColumn("location_id", monotonically_increasing_id())

    dim_time = batch_df.select(
        col("transaction_hour"),
        col("transaction_day_of_week"),
        col("transaction_month"),
        col("Is_Weekend").alias("is_weekend")
    ).dropDuplicates() \
     .withColumn("time_id", monotonically_increasing_id())

    # =================================================
    # Fact Table
    # =================================================

    fact_transactions = batch_df.select(
        col("Transaction_ID").alias("transaction_id"),
        col("User_ID").alias("customer_id"),

        col("Transaction_Amount").alias("transaction_amount"),
        col("Account_Balance").alias("account_balance"),

        col("Transaction_Distance").alias("transaction_distance"),
        col("Daily_Transaction_Count").alias("daily_transaction_count"),
        col("Avg_Transaction_Amount_7d").alias("avg_transaction_amount_7d"),
        col("Failed_Transaction_Count_7d").alias("failed_transaction_count_7d"),

        col("balance_ratio"),

        col("high_amount_flag"),
        col("is_night"),
        col("high_login_attempts"),
        col("new_account"),

        col("fraud_risk_score"),
        col("risk_level"),

        col("Fraud_Label").alias("is_fraud"),

        col("transaction_hour"),
        col("transaction_day_of_week"),
        col("transaction_month"),

        col("Transaction_Type").alias("transaction_type"),
        col("Authentication_Method").alias("payment_method"),
        col("Merchant_Category").alias("product_category"),
        col("Device_Type").alias("device_used"),
        col("Location").alias("customer_location")

    ).dropDuplicates(["transaction_id"])

    # =================================================
    # Write CSV Files
    # =================================================

    dim_customer.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/dim_customer")

    dim_product.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/dim_product")

    dim_payment.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/dim_payment")

    dim_device.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/dim_device")

    dim_location.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/dim_location")

    dim_time.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/dim_time")

    fact_transactions.write.mode("append").option("header", True).csv(f"{OUTPUT_PATH}/fact_transactions")

    print(f"Batch {batch_id} written successfully")

# =====================================================
# Streaming Query
# =====================================================

query = featured_df.writeStream \
    .foreachBatch(write_warehouse_tables) \
    .option("checkpointLocation", CHECKPOINT_PATH) \
    .start()

query.awaitTermination()
