import os
from pyspark.sql import SparkSession

OUT = os.getenv("PREPARED_DIR", "data/prepared")


def main():
    spark = (
        SparkSession.builder
        .appName("prepare-validation")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )

    original_train = spark.read.parquet(f"{OUT}/train")

    train_v2, validation = original_train.randomSplit(
        [0.8, 0.2], seed=42
    )

    train_v2.write.mode("overwrite").parquet(
        f"{OUT}/train_v2"
    )

    validation.write.mode("overwrite").parquet(
        f"{OUT}/validation"
    )

    print("\n=== TRAIN V2 ===")
    train_v2.groupBy("any_toxic").count().show()

    print("\n=== VALIDATION ===")
    validation.groupBy("any_toxic").count().show()

    print("\n=== TEST ORIGINAL ===")
    spark.read.parquet(f"{OUT}/test") \
        .groupBy("any_toxic").count().show()

    spark.stop()


if __name__ == "__main__":
    main()