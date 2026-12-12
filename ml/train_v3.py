"""Expériences Spark séquentielles sur train et validation, avec reprise par candidat."""
import json
from itertools import groupby

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import functions as F

from features_v3 import feature_stages
from model_catalog import MODEL_PATHS
from preprocess import TARGETS
from splits_v3 import PREPARED_V3, RUNS, write_json
from study_metrics import binary_metrics, collect_scores, report, select_threshold

# (nom, ordre max. des n-grammes, dimension, filtrage, pondération, reg, elastic net, itérations)
EXPERIMENTS = [
    ("01_bigrams_unweighted", 2, 65536, False, "none", .03, 0., 24),
    ("02_bigrams_sqrt", 2, 65536, False, "sqrt", .03, 0., 24),
    ("03_bigrams_capped_enet", 2, 65536, False, "cap20", .012, .08, 34),
    ("04_bigrams_stop_128k", 2, 131072, True, "sqrt", .02, 0., 30),
    ("05_trigrams_keep_128k", 3, 131072, False, "sqrt", .02, 0., 30),
]


def fit_candidate(train, validation, definition, weights):
    name, ngrams, size, remove_stop, strategy, regularization, elastic, iterations = definition
    classifiers, thresholds, scores, class_weights, convergence = [], {}, {}, {}, {}
    for label in TARGETS:
        weight = weights[label][strategy]
        estimator = LogisticRegression(
            labelCol=label, predictionCol=f"pred_{label}", probabilityCol=f"prob_{label}",
            rawPredictionCol=f"raw_{label}", regParam=regularization, elasticNetParam=elastic,
            maxIter=iterations, maxBlockSizeInMB=0.5,
        )
        source = train
        if weight != 1:
            source = train.withColumn("fit_weight", F.when(F.col(label) == 1, weight).otherwise(1.0))
            estimator.setWeightCol("fit_weight")
        model = estimator.fit(source)
        labels, probabilities = collect_scores(model.transform(validation), [label])
        threshold = select_threshold(labels, probabilities)
        model.setThreshold(threshold)
        thresholds[label] = threshold
        scores[label] = binary_metrics(labels, probabilities, probabilities > threshold)
        class_weights[label] = weight
        convergence[label] = model.summary.totalIterations
        classifiers.append(model)
        print(f"{name} / {label}: F1 validation={scores[label]['f1']:.4f}, seuil={threshold:.5f}", flush=True)
    results = {
        "name": name,
        "parameters": {
            "ngrams": ngrams, "dimensions": size, "remove_stop_words": remove_stop, "weight_strategy": strategy,
            "regParam": regularization, "elasticNetParam": elastic, "maxIter": iterations,
        },
        "positive_class_weights": class_weights, "iterations": convergence, "thresholds": thresholds,
        "validation": report(scores),
    }
    return classifiers, results


def validation_rank(record):
    scores = record["validation"]
    categories = scores["categories"]
    balanced = (scores["macro_f1"] + categories["any_toxic"]["f1"]) / 2
    rare = (categories["threat"]["f1"] + categories["identity_hate"]["f1"]) / 2
    return balanced, rare


def train(spark):
    output = MODEL_PATHS["v3"]
    if output.exists():
        raise FileExistsError(f"Un modèle V3 existe déjà dans {output}.")
    audit = json.loads((RUNS / "splits.json").read_text(encoding="utf-8"))
    train_raw = spark.read.parquet(str(PREPARED_V3 / "train")).repartition(9).persist(StorageLevel.DISK_ONLY)
    valid_raw = spark.read.parquet(str(PREPARED_V3 / "validation")).repartition(6).persist(StorageLevel.DISK_ONLY)
    class_counts = train_raw.agg(F.count("*").alias("total"), *[F.sum(label).alias(label) for label in TARGETS]).first()
    if class_counts.total != audit["v3"]["train"] or valid_raw.count() != audit["v3"]["validation"]:
        raise RuntimeError("Les tailles des partitions V3 ne correspondent pas à l’audit.")
    weights = {}
    for label in TARGETS:
        positives = class_counts[label]
        if not 0 < positives < class_counts.total:
            raise ValueError(f"Une seule classe pour {label}")
        ratio = (class_counts.total - positives) / positives
        weights[label] = {"none": 1., "sqrt": ratio ** .5, "cap20": min(20., ratio)}

    best = None
    for (ngrams, size, stop), group in groupby(EXPERIMENTS, lambda definition: definition[1:4]):
        configs = list(group)
        if all((RUNS / f"{definition[0]}.json").is_file() for definition in configs):
            for name, *_ in configs:
                record = json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))
                if best is None or validation_rank(record) > validation_rank(best):
                    best = record
            continue
        feature_model = Pipeline(stages=feature_stages(ngrams, size, stop)).fit(train_raw)
        tr = feature_model.transform(train_raw).select("features", *TARGETS).persist(StorageLevel.MEMORY_AND_DISK)
        va = feature_model.transform(valid_raw).select("features", *TARGETS).persist(StorageLevel.MEMORY_AND_DISK)
        tr.count()
        va.count()
        try:
            for definition in configs:
                name = definition[0]
                report_path = RUNS / f"{name}.json"
                if report_path.is_file():
                    record = json.loads(report_path.read_text(encoding="utf-8"))
                else:
                    classifiers, record = fit_candidate(tr, va, definition, weights)
                    if best is None or validation_rank(record) > validation_rank(best):
                        artifact = RUNS / "candidates" / name
                        PipelineModel(stages=[*feature_model.stages, *classifiers]).write().overwrite().save(str(artifact))
                    write_json(report_path, record)
                if best is None or validation_rank(record) > validation_rank(best):
                    best = record
        finally:
            tr.unpersist(blocking=True)
            va.unpersist(blocking=True)
    write_json(RUNS / "selection.json", best)
    (RUNS / "candidates" / best["name"]).rename(output)
    print(f"V3 sélectionné sur validation : {best['name']} → {output}", flush=True)
