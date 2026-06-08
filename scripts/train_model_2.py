from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    hour,
    dayofweek,
    month,
    when,
    lit,
    least,
    row_number,
    round as spark_round,
)
from pyspark.sql.window import Window

from pyspark.ml import Pipeline
from pyspark.ml.functions import vector_to_array
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator


# ==============================
# PATHS
# ==============================

DATA_PATH = "/mnt/data/input data/synthetic_fraud_dataset.csv"
MODEL_OUTPUT_PATH = "/opt/spark/models/fraud_detection_model_2"


# ==============================
# SETTINGS
# ==============================

# Risk score levels:
# 0%  - 29.99% = SAFE
# 30% - 59.99% = WARNING
# 60% - 100%   = FRAUD
WARNING_THRESHOLD = 30.0
FRAUD_THRESHOLD   = 60.0

# Use False to avoid Spark Window warning and usually get better balanced training/testing.
# Use True if you want realistic time-based split.
USE_TIME_BASED_SPLIT = False

# Increase fraud weight to reduce missed fraud cases.
FRAUD_WEIGHT_MULTIPLIER = 1.25


# ==============================
# HELPERS
# ==============================

def calculate_binary_metrics(predictions_df, prediction_col, title):
    print("\n==============================")
    print(title)
    print("==============================")

    tp = predictions_df.filter((col("label") == 1.0) & (col(prediction_col) == 1.0)).count()
    tn = predictions_df.filter((col("label") == 0.0) & (col(prediction_col) == 0.0)).count()
    fp = predictions_df.filter((col("label") == 0.0) & (col(prediction_col) == 1.0)).count()
    fn = predictions_df.filter((col("label") == 1.0) & (col(prediction_col) == 0.0)).count()

    total     = tp + tn + fp + fn
    accuracy  = (tp + tn) / total            if total > 0                    else 0
    precision = tp / (tp + fp)               if (tp + fp) > 0                else 0
    recall    = tp / (tp + fn)               if (tp + fn) > 0                else 0
    f1        = 2 * precision * recall / (precision + recall) \
                                             if (precision + recall) > 0     else 0

    print("True Positives:", tp)
    print("True Negatives:", tn)
    print("False Positives:", fp)
    print("False Negatives:", fn)
    print(f"Accuracy:        {accuracy:.4f}")
    print(f"Fraud Precision: {precision:.4f}")
    print(f"Fraud Recall:    {recall:.4f}")
    print(f"Fraud F1:        {f1:.4f}")

    return {
        "tp": tp, "tn": tn, "fp": fp, "fn": fn,
        "accuracy": accuracy, "precision": precision,
        "recall": recall, "f1": f1,
    }


# ==============================
# MAIN
# ==============================

def main(spark):

    # ----------------------------------------------------------
    # 1. READ DATASET
    # ----------------------------------------------------------
    print("\n==============================")
    print("1. READING DATASET")
    print("==============================")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(DATA_PATH)
    )

    print("Rows:", df.count())
    print("Columns:", len(df.columns))
    print("\nOriginal schema:")
    df.printSchema()

    # ----------------------------------------------------------
    # 2. FEATURE ENGINEERING
    # ----------------------------------------------------------
    print("\n==============================")
    print("2. FEATURE ENGINEERING")
    print("==============================")

    # ── Timestamp features ─────────────────────────────────────
    df = df.withColumn("event_timestamp",      to_timestamp(col("Timestamp"), "M/d/yyyy H:mm"))
    df = df.withColumn("transaction_hour",     hour(col("event_timestamp")))
    df = df.withColumn("transaction_day_of_week", dayofweek(col("event_timestamp")))
    df = df.withColumn("transaction_month",    month(col("event_timestamp")))

    # ── Label ──────────────────────────────────────────────────
    df = df.withColumn("label", col("Fraud_Label").cast("double"))

    # ── Base numeric features ──────────────────────────────────
    # FIX #1 (Data Leakage): Removed IP_Address_Flag and Previous_Fraudulent_Activity.
    # Both are derived from or strongly correlated with the fraud label and will
    # not be reliably available in real-time Kafka data the same way they exist
    # in the historical dataset.
    #
    # FIX #2 (Risk_Score removed): Risk_Score is dropped entirely from inputs.
    # The model will compute its own risk score via the engineered features below,
    # which are all derivable from raw transaction data at inference time.
    base_numeric_features = [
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

    for column_name in base_numeric_features:
        df = df.withColumn(column_name, col(column_name).cast("double"))

    # ── Engineered features ────────────────────────────────────
    df = df.withColumn(
        "amount_to_balance_ratio",
        col("Transaction_Amount") / (col("Account_Balance") + lit(1.0))
    )

    df = df.withColumn(
        "amount_vs_avg_7d",
        col("Transaction_Amount") / (col("Avg_Transaction_Amount_7d") + lit(1.0))
    )

    # FIX #4 (failed_txn_ratio denominator mismatch):
    # Failed_Transaction_Count_7d is a 7-day count, but Daily_Transaction_Count
    # is a 1-day count — dividing them directly produces ratios > 1 and is
    # semantically wrong. We normalise to 7 days (Daily * 7) and cap at 1.0
    # so it always represents a true [0, 1] failure rate over the same window.
    df = df.withColumn(
        "failed_txn_ratio",
        least(
            col("Failed_Transaction_Count_7d") / ((col("Daily_Transaction_Count") * lit(7.0)) + lit(1.0)),
            lit(1.0)
        )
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

    engineered_numeric_features = [
        "amount_to_balance_ratio",
        "amount_vs_avg_7d",
        "failed_txn_ratio",
        "balance_after_transaction",
        "is_night_transaction",
        "is_large_amount_vs_avg",
    ]

    numeric_features     = base_numeric_features + engineered_numeric_features
    categorical_features = [
        "Transaction_Type",
        "Device_Type",
        "Location",
        "Merchant_Category",
        "Card_Type",
        "Authentication_Method",
    ]

    required_columns = numeric_features + categorical_features + ["label", "event_timestamp"]
    df = df.dropna(subset=required_columns)

    print("Clean rows:", df.count())
    print("\nFraud label distribution:")
    df.groupBy("label").count().orderBy("label").show()

    print("\nFeatures used by model:")
    for feature in numeric_features + categorical_features:
        print("-", feature)

    # ----------------------------------------------------------
    # 3. TRAIN / TEST SPLIT
    # ----------------------------------------------------------
    print("\n==============================")
    print("3. TRAIN / TEST SPLIT")
    print("==============================")

    if USE_TIME_BASED_SPLIT:
        print("Using time-based split.")
        total_count  = df.count()
        window_spec  = Window.orderBy("event_timestamp")
        df           = df.withColumn("row_number", row_number().over(window_spec))
        train_limit  = int(total_count * 0.80)
        train_df     = df.filter(col("row_number") <= train_limit)
        test_df      = df.filter(col("row_number") >  train_limit)
    else:
        print("Using random split.")
        train_df, test_df = df.randomSplit([0.80, 0.20], seed=42)

    # FIX #5 (No caching): Cache both DataFrames before they are used multiple times
    # (count, groupBy, fit, transform). Without this Spark recomputes the full DAG
    # lineage on every action, which is expensive.
    train_df.cache()
    test_df.cache()

    print("Train rows:", train_df.count())
    print("Test rows:",  test_df.count())

    print("\nTrain label distribution:")
    train_df.groupBy("label").count().orderBy("label").show()

    print("\nTest label distribution:")
    test_df.groupBy("label").count().orderBy("label").show()

    # ----------------------------------------------------------
    # 4. CLASS WEIGHTS  (training data only)
    # ----------------------------------------------------------
    print("\n==============================")
    print("4. CLASS WEIGHTS")
    print("==============================")

    label_counts      = train_df.groupBy("label").count().collect()
    label_count_dict  = {row["label"]: row["count"] for row in label_counts}

    total_train = sum(label_count_dict.values())   # FIX #6: derived from actual train counts, not pre-dropna total
    count_0     = label_count_dict.get(0.0, 1)
    count_1     = label_count_dict.get(1.0, 1)

    weight_0 = total_train / (2.0 * count_0)
    weight_1 = (total_train / (2.0 * count_1)) * FRAUD_WEIGHT_MULTIPLIER

    print("Safe class count:",  count_0)
    print("Fraud class count:", count_1)
    print("Weight for safe class  (0):", weight_0)
    print("Weight for fraud class (1):", weight_1)

    # FIX #3 (Unused class_weight on test_df): class_weight is meaningful only
    # during model.fit(). Applying it to test_df was misleading and wasted a
    # transformation — removed entirely from test_df.
    train_df = train_df.withColumn(
        "class_weight",
        when(col("label") == 1.0, lit(weight_1)).otherwise(lit(weight_0))
    )

    # ----------------------------------------------------------
    # 5. ML PIPELINE
    # ----------------------------------------------------------
    print("\n==============================")
    print("5. BUILDING ML PIPELINE")
    print("==============================")

    indexers = [
        StringIndexer(
            inputCol=column_name,
            outputCol=f"{column_name}_index",
            handleInvalid="keep"
        )
        for column_name in categorical_features
    ]

    indexed_columns  = [f"{column_name}_index"   for column_name in categorical_features]
    encoded_columns  = [f"{column_name}_encoded" for column_name in categorical_features]

    encoder = OneHotEncoder(
        inputCols=indexed_columns,
        outputCols=encoded_columns,
        handleInvalid="keep"
    )

    assembler = VectorAssembler(
        inputCols=numeric_features + encoded_columns,
        outputCol="features",
        handleInvalid="keep"
    )

    model_algorithm = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        weightCol="class_weight",
        predictionCol="prediction",
        probabilityCol="probability",
        rawPredictionCol="rawPrediction",
        numTrees=300,
        maxDepth=12,
        maxBins=64,
        minInstancesPerNode=2,
        subsamplingRate=0.9,
        featureSubsetStrategy="sqrt",
        seed=42
    )

    pipeline = Pipeline(stages=indexers + [encoder, assembler, model_algorithm])

    # ----------------------------------------------------------
    # 6. TRAINING
    # ----------------------------------------------------------
    print("\n==============================")
    print("6. TRAINING MODEL")
    print("==============================")

    model = pipeline.fit(train_df)
    print("Model training finished.")

    # ----------------------------------------------------------
    # 7. EVALUATION
    # ----------------------------------------------------------
    print("\n==============================")
    print("7. EVALUATING MODEL")
    print("==============================")

    predictions = model.transform(test_df)

    # probability[1] = fraud probability
    predictions = predictions.withColumn(
        "fraud_probability",
        vector_to_array(col("probability"))[1]
    )

    predictions = predictions.withColumn(
        "fraud_score",
        spark_round(col("fraud_probability") * lit(100.0), 2)
    )

    predictions = predictions.withColumn(
        "risk_level",
        when(col("fraud_score") >= lit(FRAUD_THRESHOLD),   lit("FRAUD"))
        .when(col("fraud_score") >= lit(WARNING_THRESHOLD), lit("WARNING"))
        .otherwise(lit("SAFE"))
    )

    auc_evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    )

    accuracy_evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="accuracy"
    )

    f1_evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="f1"
    )

    auc       = auc_evaluator.evaluate(predictions)
    accuracy  = accuracy_evaluator.evaluate(predictions)
    f1_score  = f1_evaluator.evaluate(predictions)

    print("\n==============================")
    print("MODEL METRICS - DEFAULT PREDICTION")
    print("==============================")
    print(f"AUC:      {auc:.4f}")
    print(f"Accuracy: {accuracy:.4f}")
    print(f"F1 Score: {f1_score:.4f}")

    print("\nDefault confusion matrix:")
    predictions.groupBy("label", "prediction").count().orderBy("label", "prediction").show()

    calculate_binary_metrics(
        predictions_df=predictions,
        prediction_col="prediction",
        title="FRAUD CLASS METRICS - DEFAULT PREDICTION"
    )

    # ----------------------------------------------------------
    # 8. FRAUD SCORE SAMPLE
    # ----------------------------------------------------------
    print("\n==============================")
    print("8. FRAUD SCORE SAMPLE")
    print("==============================")

    sample_columns = [
        "Transaction_ID",
        "Transaction_Amount",
        "Account_Balance",
        "label",
        "prediction",
        "fraud_score",
        "risk_level",
    ]

    existing_sample_columns = [c for c in sample_columns if c in predictions.columns]
    predictions.select(*existing_sample_columns).orderBy(col("fraud_score").desc()).show(30, truncate=False)

    # ----------------------------------------------------------
    # 9. RISK LEVEL DISTRIBUTION
    # ----------------------------------------------------------
    print("\n==============================")
    print("9. RISK LEVEL DISTRIBUTION")
    print("==============================")

    predictions.groupBy("risk_level").count().orderBy("risk_level").show()

    print("\nRisk level vs real label:")
    predictions.groupBy("risk_level", "label").count().orderBy("risk_level", "label").show()

    # ----------------------------------------------------------
    # 10. RISK-BASED EVALUATION
    # ----------------------------------------------------------
    print("\n==============================")
    print("10. RISK-BASED EVALUATION")
    print("==============================")

    # Option A — WARNING + FRAUD both treated as suspicious
    # Useful when you want to route both to a review dashboard.
    risk_predictions_warning_and_fraud = predictions.withColumn(
        "prediction_risk_based",
        when(col("risk_level").isin("WARNING", "FRAUD"), lit(1.0)).otherwise(lit(0.0))
    )
    calculate_binary_metrics(
        predictions_df=risk_predictions_warning_and_fraud,
        prediction_col="prediction_risk_based",
        title="RISK METRICS - WARNING + FRAUD ARE SUSPICIOUS"
    )

    # Option B — Only FRAUD treated as suspicious (stricter).
    risk_predictions_fraud_only = predictions.withColumn(
        "prediction_fraud_only",
        when(col("risk_level") == "FRAUD", lit(1.0)).otherwise(lit(0.0))
    )
    calculate_binary_metrics(
        predictions_df=risk_predictions_fraud_only,
        prediction_col="prediction_fraud_only",
        title="RISK METRICS - ONLY FRAUD IS SUSPICIOUS"
    )

    # ----------------------------------------------------------
    # 11. THRESHOLD TESTING
    # ----------------------------------------------------------
    # FIX #7 (Overlap): Removed 30.0 and 60.0 from the loop because they
    # duplicate the WARNING+FRAUD and FRAUD-only evaluations above exactly.
    # The remaining thresholds cover the spectrum between those anchors.
    # Lower threshold = fewer missed fraud cases but more false alarms.
    # Higher threshold = fewer false alarms but more missed fraud cases.
    print("\n==============================")
    print("11. THRESHOLD TESTING")
    print("==============================")

    test_thresholds = [70.0, 65.0, 55.0, 50.0, 45.0, 40.0, 35.0, 25.0, 20.0]

    for threshold in test_thresholds:
        threshold_predictions = predictions.withColumn(
            "prediction_custom_threshold",
            when(col("fraud_score") >= lit(threshold), lit(1.0)).otherwise(lit(0.0))
        )
        calculate_binary_metrics(
            predictions_df=threshold_predictions,
            prediction_col="prediction_custom_threshold",
            title=f"THRESHOLD TEST - FRAUD_SCORE >= {threshold}"
        )

    # ----------------------------------------------------------
    # 12. SAVE MODEL
    # ----------------------------------------------------------
    print("\n==============================")
    print("12. SAVING MODEL")
    print("==============================")

    model.write().overwrite().save(MODEL_OUTPUT_PATH)
    print("Model saved to:", MODEL_OUTPUT_PATH)

    print("\n==============================")
    print("FINAL NOTES")
    print("==============================")
    print("fraud_score is derived from model probability output (not a raw input).")
    print("risk_level is assigned from fraud_score thresholds.")
    print("  SAFE    = fraud_score < 30")
    print("  WARNING = fraud_score >= 30 and < 60")
    print("  FRAUD   = fraud_score >= 60")
    print("\nTraining pipeline completed successfully.")


# ==============================
# ENTRY POINT
# ==============================

if __name__ == "__main__":
    # FIX #8 (spark.stop() safety): Wrapped in try/finally so the Spark session
    # is always cleanly stopped even if an exception is raised mid-pipeline.
    spark = (
        SparkSession.builder
        .appName("TrainFraudDetectionModel")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        main(spark)
    finally:
        spark.stop()