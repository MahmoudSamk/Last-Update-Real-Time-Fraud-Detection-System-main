from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    hour,
    dayofweek,
    month,
    when,
    lit,
    row_number,
)
from pyspark.sql.window import Window

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator


##DATA_PATH = r"D:\Samak\capstone_project\Real-Time-Fraud-Detection-System\data\input data\synthetic_fraud_dataset.csv"
##MODEL_OUTPUT_PATH = r"D:\Samak\capstone_project\Real-Time-Fraud-Detection-System\models\fraud_detection_model"
DATA_PATH = "/mnt/data/input data/synthetic_fraud_dataset.csv"
MODEL_OUTPUT_PATH = "/opt/spark/models/fraud_detection_model"

def main():
    spark = (
        SparkSession.builder
        .appName("TrainFraudDetectionModel")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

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

    print("\n==============================")
    print("2. FEATURE ENGINEERING")
    print("==============================")

    df = df.withColumn(
        "event_timestamp",
        to_timestamp(col("Timestamp"), "M/d/yyyy H:mm")
    )

    df = df.withColumn("transaction_hour", hour(col("event_timestamp")))
    df = df.withColumn("transaction_day_of_week", dayofweek(col("event_timestamp")))
    df = df.withColumn("transaction_month", month(col("event_timestamp")))

    df = df.withColumn("label", col("Fraud_Label").cast("double"))

    numeric_features = [
        "Transaction_Amount",
        "Account_Balance",
        "IP_Address_Flag",
        "Previous_Fraudulent_Activity",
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

    categorical_features = [
        "Transaction_Type",
        "Device_Type",
        "Location",
        "Merchant_Category",
        "Card_Type",
        "Authentication_Method",
    ]

    for column_name in numeric_features:
        df = df.withColumn(column_name, col(column_name).cast("double"))

    required_columns = numeric_features + categorical_features + ["label", "event_timestamp"]
    df = df.dropna(subset=required_columns)

    print("Clean rows:", df.count())

    print("\nFraud label distribution:")
    df.groupBy("label").count().orderBy("label").show()

    print("\n==============================")
    print("3. TRAIN / TEST SPLIT")
    print("==============================")

    total_count = df.count()

    window_spec = Window.orderBy("event_timestamp")
    df = df.withColumn("row_number", row_number().over(window_spec))

    train_limit = int(total_count * 0.80)

    train_df = df.filter(col("row_number") <= train_limit)
    test_df = df.filter(col("row_number") > train_limit)

    print("Train rows:", train_df.count())
    print("Test rows:", test_df.count())

    print("\n==============================")
    print("4. CLASS WEIGHTS")
    print("==============================")

    label_counts = train_df.groupBy("label").count().collect()
    label_count_dict = {row["label"]: row["count"] for row in label_counts}

    total_train = train_df.count()
    count_0 = label_count_dict.get(0.0, 1)
    count_1 = label_count_dict.get(1.0, 1)

    weight_0 = total_train / (2.0 * count_0)
    weight_1 = total_train / (2.0 * count_1)

    print("Safe class count:", count_0)
    print("Fraud class count:", count_1)
    print("Weight for safe class 0:", weight_0)
    print("Weight for fraud class 1:", weight_1)

    train_df = train_df.withColumn(
        "class_weight",
        when(col("label") == 1.0, lit(weight_1)).otherwise(lit(weight_0))
    )

    test_df = test_df.withColumn(
        "class_weight",
        when(col("label") == 1.0, lit(weight_1)).otherwise(lit(weight_0))
    )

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

    indexed_columns = [f"{column_name}_index" for column_name in categorical_features]
    encoded_columns = [f"{column_name}_encoded" for column_name in categorical_features]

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
        numTrees=100,
        maxDepth=8,
        seed=42
    )

    pipeline = Pipeline(
        stages=indexers + [encoder, assembler, model_algorithm]
    )

    print("\n==============================")
    print("6. TRAINING MODEL")
    print("==============================")

    model = pipeline.fit(train_df)

    print("Model training finished.")

    print("\n==============================")
    print("7. EVALUATING MODEL")
    print("==============================")

    predictions = model.transform(test_df)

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

    auc = auc_evaluator.evaluate(predictions)
    accuracy = accuracy_evaluator.evaluate(predictions)
    f1_score = f1_evaluator.evaluate(predictions)

    print("\n==============================")
    print("MODEL METRICS")
    print("==============================")
    print(f"AUC:      {auc:.4f}")
    print(f"Accuracy: {accuracy:.4f}")
    print(f"F1 Score: {f1_score:.4f}")

    print("\nConfusion matrix:")
    predictions.groupBy("label", "prediction").count().orderBy("label", "prediction").show()

    tp = predictions.filter((col("label") == 1.0) & (col("prediction") == 1.0)).count()
    tn = predictions.filter((col("label") == 0.0) & (col("prediction") == 0.0)).count()
    fp = predictions.filter((col("label") == 0.0) & (col("prediction") == 1.0)).count()
    fn = predictions.filter((col("label") == 1.0) & (col("prediction") == 0.0)).count()

    fraud_precision = tp / (tp + fp) if (tp + fp) > 0 else 0
    fraud_recall = tp / (tp + fn) if (tp + fn) > 0 else 0
    fraud_f1 = (
        2 * fraud_precision * fraud_recall / (fraud_precision + fraud_recall)
        if (fraud_precision + fraud_recall) > 0
        else 0
    )

    print("\nFraud class metrics:")
    print("True Positives:", tp)
    print("True Negatives:", tn)
    print("False Positives:", fp)
    print("False Negatives:", fn)
    print(f"Fraud Precision: {fraud_precision:.4f}")
    print(f"Fraud Recall:    {fraud_recall:.4f}")
    print(f"Fraud F1:        {fraud_f1:.4f}")

    print("\n==============================")
    print("8. SAVING MODEL")
    print("==============================")

    model.write().overwrite().save(MODEL_OUTPUT_PATH)

    print("Model saved to:", MODEL_OUTPUT_PATH)
    print("\nTraining pipeline completed successfully.")

    spark.stop()


if __name__ == "__main__":
    main()