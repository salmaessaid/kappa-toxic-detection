"""Commandes de préparation, d'entraînement et d'évaluation de l'étude V3."""
import argparse
from pathlib import Path

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from model_catalog import MODEL_PATHS, model_input
from preprocess import LABELS, TARGETS
from splits_v3 import HISTORICAL, RUNS, prepare, with_keys, write_json
from study_metrics import binary_metrics, classification_metrics, collect_scores, report
from train_v3 import train


def known_comments(spark, include_test=False):
    paths = [str(HISTORICAL / "train")]
    if include_test:
        paths.append(str(HISTORICAL / "test"))
    return (spark.read.parquet(*paths).select("id", F.col("comment_text").alias("text"))
            .withColumn("split", F.lit("known")))


def without_known_comments(candidates, known):
    candidate_keys = with_keys(candidates.select("id", "text").withColumn("split", F.lit("candidate")))
    known_keys = with_keys(known).select("key").distinct()
    shared_ids = candidate_keys.join(known_keys, "key").select("id").distinct()
    return candidates.join(shared_ids, "id", "left_anti")


def official_test(spark):
    comments, labels = Path("data/test.csv"), Path("data/test_labels.csv")
    if not (comments.is_file() and labels.is_file()):
        return None
    annotated = spark.read.csv(str(labels), header=True)
    for label in LABELS:
        annotated = annotated.withColumn(label, F.col(label).cast("double")).filter(F.col(label).isin(0, 1))
    document = spark.read.csv(str(comments), header=True, multiLine=True, quote='"', escape='"')
    return (document.select("id", F.col("comment_text").alias("text")).filter("text IS NOT NULL")
            .join(annotated, "id").withColumn("any_toxic", F.greatest(*LABELS)))


def evaluate(spark):
    historical = spark.read.parquet(str(HISTORICAL / "test")).select("id", F.col("comment_text").alias("text"), *TARGETS)
    unchanged = historical.repartition(6).persist(StorageLevel.DISK_ONLY)
    unseen = without_known_comments(unchanged, known_comments(spark)).persist(StorageLevel.DISK_ONLY)
    sets = {"historical": unchanged, "historical_without_overlap": unseen}
    independent = official_test(spark)
    if independent is not None:
        sets["official_annotated_without_overlap"] = without_known_comments(
            independent, known_comments(spark, include_test=True)
        ).persist(StorageLevel.DISK_ONLY)
    results = {
        "official_available": independent is not None,
        "official_annotated_rows": independent.count() if independent is not None else None,
        "datasets": {name: {"rows": df.count(), "models": {}} for name, df in sets.items()},
    }
    progress = RUNS / "evaluation-in-progress.json"
    for version, path in MODEL_PATHS.items():
        model = PipelineModel.load(str(path))
        for name, frame in sets.items():
            labels, scores, predictions = collect_scores(
                model.transform(model_input(frame, version)), include_predictions=True
            ).reshape(3, len(TARGETS), -1)
            categories = {
                target: binary_metrics(labels[i], scores[i], predictions[i])
                for i, target in enumerate(TARGETS)
            }
            metrics = report(categories)
            visible = {"any_toxic": classification_metrics(labels[0], predictions[0])}
            for i, target in enumerate(LABELS, start=1):
                visible[target] = classification_metrics(labels[i], predictions[i] * predictions[0])
            metrics["streaming_display"] = report(visible)
            metrics["thresholds"] = {
                stage.getLabelCol(): stage.getThreshold() for stage in model.stages if hasattr(stage, "getThreshold")
            }
            results["datasets"][name]["models"][version] = metrics
            print(f"{name} / {version}: F1 global={categories['any_toxic']['f1']:.4f}, "
                  f"macro-F1={metrics['macro_f1']:.4f}", flush=True)
            write_json(progress, results)
    progress.replace(RUNS / "evaluation.json")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=("prepare", "train", "evaluate"))
    args = parser.parse_args(argv)
    jobs = {"prepare": prepare, "train": train, "evaluate": evaluate}
    spark = (SparkSession.builder.master("local[3]").appName(f"toxicity-v3-{args.task}")
             .config("spark.sql.shuffle.partitions", "12").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        jobs[args.task](spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
