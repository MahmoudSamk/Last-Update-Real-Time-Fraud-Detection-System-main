import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    dayofweek,
    from_json,
    hour,
    month,
    monotonically_increasing_id,
    to_date,
    to_timestamp,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fraud_transactions")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/mnt/data/checkpoints/fraud_snowflake")

SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "")
SNOWFLAKE_URL = os.getenv(
    "SNOWFLAKE_URL",
    f"{SNOWFLAKE_ACCOUNT}.snowflakecomputing.com" if SNOWFLAKE_ACCOUNT else "",
)

SNOWFLAKE_OPTIONS = {
    "sfURL": SNOWFLAKE_URL,
    "sfDatabase": os.getenv("SNOWFLAKE_DATABASE", "FRAUD_WAREHOUSE"),
    "sfSchema": os.getenv("SNOWFLAKE_SCHEMA", "PUBLIC"),
    "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "FRAUD_DATA_WH"),
    "sfUser": os.getenv("SNOWFLAKE_USER", ""),
    "sfPassword": os.getenv("SNOWFLAKE_PASSWORD", ""),
}

snowflake_role = os.getenv("SNOWFLAKE_ROLE")
if snowflake_role:
    SNOWFLAKE_OPTIONS["sfRole"] = snowflake_role

missing_snowflake_settings = [
    key for key, value in SNOWFLAKE_OPTIONS.items() if key != "sfRole" and not value
]
if missing_snowflake_settings:
    missing = ", ".join(missing_snowflake_settings)
    raise RuntimeError(f"Missing required Snowflake configuration: {missing}")


spark = (
    SparkSession.builder.appName("Fraud Detection Streaming Snowflake")
    .config(
        "spark.jars.packages",
        ",".join(
            [
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4",
                "net.snowflake:snowflake-jdbc:3.16.1",
                "net.snowflake:spark-snowflake_2.12:2.16.0-spark_3.4",
            ]
        ),
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


schema = StructType(
    [
        StructField("Transaction_ID", StringType(), True),
        StructField("User_ID", StringType(), True),
        StructField("Transaction_Amount", DoubleType(), True),
        StructField("Transaction_Type", StringType(), True),
        StructField("Timestamp", StringType(), True),
        StructField("Account_Balance", DoubleType(), True),
        StructField("Device_Type", StringType(), True),
        StructField("Location", StringType(), True),
        StructField("Merchant_Category", StringType(), True),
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
        StructField("Fraud_Label", IntegerType(), True),
    ]
)


kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

transactions_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_value").select(
    from_json(col("json_value"), schema).alias("data")
).select("data.*")

featured_df = (
    transactions_df.withColumn("event_timestamp", to_timestamp(col("Timestamp")))
    .withColumn("transaction_date", to_date(col("event_timestamp")))
    .withColumn("transaction_hour", hour(col("event_timestamp")))
    .withColumn("transaction_day_of_week", dayofweek(col("event_timestamp")))
    .withColumn("transaction_month", month(col("event_timestamp")))
    .withColumn("high_amount_flag", when(col("Transaction_Amount") > 1000, 1).otherwise(0))
    .withColumn(
        "is_night",
        when((col("transaction_hour") >= 1) & (col("transaction_hour") <= 5), 1).otherwise(0),
    )
    .withColumn(
        "high_login_attempts",
        when(col("Failed_Transaction_Count_7d") > 3, 1).otherwise(0),
    )
    .withColumn("new_account", when(col("Card_Age") < 30, 1).otherwise(0))
    .withColumn(
        "balance_ratio",
        when(
            col("Account_Balance") > 0,
            col("Transaction_Amount") / col("Account_Balance"),
        ).otherwise(0),
    )
    .withColumn(
        "fraud_risk_score",
        col("high_amount_flag") * 0.20
        + col("is_night") * 0.15
        + col("high_login_attempts") * 0.25
        + col("new_account") * 0.10
        + when(col("balance_ratio") > 0.7, 1).otherwise(0) * 0.30,
    )
    .withColumn(
        "risk_level",
        when(col("fraud_risk_score") >= 0.70, "High")
        .when(col("fraud_risk_score") >= 0.40, "Medium")
        .otherwise("Low"),
    )
)


def write_to_snowflake(df, table_name):
    database = SNOWFLAKE_OPTIONS["sfDatabase"].upper()
    schema = SNOWFLAKE_OPTIONS["sfSchema"].upper()
    qualified_table_name = f"{database}.{schema}.{table_name.upper()}"
    use_schema_sql = f"USE DATABASE {database}; USE SCHEMA {schema}"

    (
        df.write.format("snowflake")
        .options(**SNOWFLAKE_OPTIONS)
        .option("dbtable", qualified_table_name)
        .option("preactions", use_schema_sql)
        .mode("append")
        .save()
    )


def write_snowflake(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    batch_df = batch_df.dropna(subset=["Transaction_ID", "User_ID", "event_timestamp"])

    dim_customer = batch_df.select(
        col("User_ID").alias("customer_id"),
        col("Account_Balance").alias("account_balance"),
        col("Card_Age").alias("card_age"),
        col("Previous_Fraudulent_Activity").alias("previous_fraudulent_activity"),
    ).dropDuplicates(["customer_id"])

    dim_product = (
        batch_df.select(col("Merchant_Category").alias("product_category"))
        .dropDuplicates(["product_category"])
        .withColumn("product_id", monotonically_increasing_id())
    )

    dim_payment = (
        batch_df.select(
            col("Authentication_Method").alias("payment_method"),
            col("Transaction_Type").alias("transaction_type"),
            col("Card_Type").alias("card_type"),
        )
        .dropDuplicates(["payment_method", "transaction_type", "card_type"])
        .withColumn("payment_id", monotonically_increasing_id())
    )

    dim_device = (
        batch_df.select(
            col("Device_Type").alias("device_used"),
            col("IP_Address_Flag").alias("ip_address_flag"),
        )
        .dropDuplicates(["device_used", "ip_address_flag"])
        .withColumn("device_id", monotonically_increasing_id())
    )

    dim_location = (
        batch_df.select(col("Location").alias("customer_location"))
        .dropDuplicates(["customer_location"])
        .withColumn("location_id", monotonically_increasing_id())
    )

    dim_time = (
        batch_df.select(
            col("transaction_date"),
            col("transaction_hour"),
            col("transaction_day_of_week"),
            col("transaction_month"),
            col("Is_Weekend").alias("is_weekend"),
        )
        .dropDuplicates(
            [
                "transaction_date",
                "transaction_hour",
                "transaction_day_of_week",
                "transaction_month",
                "is_weekend",
            ]
        )
        .withColumn("time_id", monotonically_increasing_id())
    )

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
        col("Risk_Score").alias("source_risk_score"),
        col("Fraud_Label").alias("is_fraud"),
        col("event_timestamp"),
        col("transaction_date"),
        col("transaction_hour"),
        col("transaction_day_of_week"),
        col("transaction_month"),
        col("Transaction_Type").alias("transaction_type"),
        col("Authentication_Method").alias("payment_method"),
        col("Merchant_Category").alias("product_category"),
        col("Device_Type").alias("device_used"),
        col("Location").alias("customer_location"),
    ).dropDuplicates(["transaction_id"])

    write_to_snowflake(dim_customer, "dim_customer")
    write_to_snowflake(dim_product, "dim_product")
    write_to_snowflake(dim_payment, "dim_payment")
    write_to_snowflake(dim_device, "dim_device")
    write_to_snowflake(dim_location, "dim_location")
    write_to_snowflake(dim_time, "dim_time")
    write_to_snowflake(fact_transactions, "fact_transactions")

    print(f"Batch {batch_id} written successfully to Snowflake")


query = (
    featured_df.writeStream.foreachBatch(write_snowflake)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()
