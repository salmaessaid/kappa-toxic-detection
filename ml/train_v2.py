"""Modele V2 : ponderation des classes et optimisation des seuils."""

import os
import json

from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    LogisticRegression,
    LogisticRegressionModel
)
from pyspark.ml.feature import (
    HashingTF,
    IDF,
    RegexTokenizer,
    StopWordsRemover
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from preprocess import TARGETS

OUT = os.getenv("PREPARED_DIR", "data/prepared")
MODEL = "models/toxicity_v2"


def main():

    spark = (
        SparkSession.builder
        .appName("train-v2")
        .master("local[2]")
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )

    train = spark.read.parquet(f"{OUT}/train_v2")
    validation = spark.read.parquet(f"{OUT}/validation")

    total = train.count()

    stages = [
        RegexTokenizer(
            inputCol="clean_text",
            outputCol="words",
            pattern=r"\s+"
        ),
        StopWordsRemover(
            inputCol="words",
            outputCol="filtered"
        ),
        HashingTF(
            inputCol="filtered",
            outputCol="tf",
            numFeatures=1 << 16
        ),
        IDF(
            inputCol="tf",
            outputCol="features",
            minDocFreq=2
        )
    ]

    # Ponderation des classes
    for t in TARGETS:

        pos = train.filter(F.col(t) == 1).count()
        neg = total - pos

        if pos == 0 or neg == 0:
            raise ValueError(f"Une seule classe pour {t}")

        weight = neg / pos

        print(f"{t}: poids positif = {weight:.3f}")

        train = train.withColumn(
            f"w_{t}",
            F.when(F.col(t) == 1, weight)
            .otherwise(1.0)
        )

        stages.append(
            LogisticRegression(
                featuresCol="features",
                labelCol=t,
                weightCol=f"w_{t}",
                predictionCol=f"pred_{t}",
                probabilityCol=f"prob_{t}",
                rawPredictionCol=f"raw_{t}",
                maxIter=50,
                regParam=0.01
            )
        )

    print("\n=== ENTRAINEMENT V2 ===")

    train = train.cache()
    model = Pipeline(stages=stages).fit(train)
    train.unpersist()

    # Predictions sur la validation
    predictions = model.transform(validation).select(
        *TARGETS,
        *[
            vector_to_array(f"prob_{t}")[1]
            .alias(f"score_{t}")
            for t in TARGETS
        ]
    ).cache()

    predictions.count()

    thresholds = {}

    print("\n=== OPTIMISATION DES SEUILS ===")

    candidates = [i / 100 for i in range(10, 96, 5)]

    for t in TARGETS:

        best_f1 = -1.0
        best_threshold = 0.5
        best_precision = 0.0
        best_recall = 0.0

        expressions = []

        for i, threshold in enumerate(candidates):

            predicted = F.col(f"score_{t}") > threshold
            actual = F.col(t) == 1

            expressions.extend([
                F.sum(
                    F.when(predicted & actual, 1).otherwise(0)
                ).alias(f"tp_{i}"),

                F.sum(
                    F.when(predicted & ~actual, 1).otherwise(0)
                ).alias(f"fp_{i}"),

                F.sum(
                    F.when(~predicted & actual, 1).otherwise(0)
                ).alias(f"fn_{i}")
            ])

        metrics = predictions.agg(*expressions).first()

        for i, threshold in enumerate(candidates):

            tp = metrics[f"tp_{i}"]
            fp = metrics[f"fp_{i}"]
            fn = metrics[f"fn_{i}"]

            precision = tp / (tp + fp) if tp + fp else 0
            recall = tp / (tp + fn) if tp + fn else 0

            f1 = (
                2 * precision * recall / (precision + recall)
                if precision + recall else 0
            )

            if f1 > best_f1:
                best_f1 = f1
                best_threshold = threshold
                best_precision = precision
                best_recall = recall

        thresholds[t] = {
            "threshold": best_threshold,
            "precision": best_precision,
            "recall": best_recall,
            "f1": best_f1
        }

        print(
            f"{t}: seuil={best_threshold:.2f}, "
            f"precision={best_precision:.3f}, "
            f"rappel={best_recall:.3f}, "
            f"F1={best_f1:.3f}"
        )

    # Appliquer les seuils optimises aux classificateurs
    for stage in model.stages:

        if isinstance(stage, LogisticRegressionModel):

            target = stage.getLabelCol()

            stage.setThreshold(
                thresholds[target]["threshold"]
            )

    predictions.unpersist()

    # Sauvegarde du modele V2
    model.write().overwrite().save(MODEL)

    with open(f"{MODEL}-thresholds.json", "w") as f:
        json.dump(thresholds, f, indent=2)

    print(f"\nModele V2 sauvegarde dans {MODEL}")

    spark.stop()


if __name__ == "__main__":
    main()