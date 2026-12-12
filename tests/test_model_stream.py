"""Vérifie les artefacts réels dans Structured Streaming, avec un flux local isolé."""
import json
from math import isclose
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession

from features_v3 import NORMALIZED, normalization
from model_catalog import MODEL_PATHS, model_input
from stream import score
from study_metrics import binary_metrics, select_threshold

COMMENTS = ["Thank you for your help with this.", "You are a stupid idiot.", "I will not hurt you."]


def main():
    labels = np.array([1., 0., 1., 0.])
    scores = np.array([.9, .7, .7, .1])
    threshold = select_threshold(labels, scores)
    measures = binary_metrics(labels, scores, scores > threshold)
    assert measures["confusion"] == {"tn": 1, "fp": 1, "fn": 0, "tp": 2}, measures
    assert isclose(measures["roc_auc"], .875), measures
    assert isclose(measures["pr_auc"], 11 / 12), measures

    spark = (SparkSession.builder.master("local[2]").appName("model-stream-test")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        normalized = normalization().transform(
            spark.createDataFrame([("I won’t hurt you! I can't do it.",)], ["text"])
        ).first()[NORMALIZED]
        assert normalized == "i will not hurt you ! i can not do it", normalized

        with TemporaryDirectory(prefix="toxicity-stream-") as temp:
            root = Path(temp)
            inbox = root / "inbox"
            inbox.mkdir()
            messages = [
                {"event_id": str(i), "timestamp": "2026-01-01T12:00:00Z", "user_id": "test",
                 "source": "offline", "lang": "en", "text": text}
                for i, text in enumerate(COMMENTS)
            ]
            foreign = {**messages[0], "event_id": "foreign", "lang": "fr"}
            (inbox / "input.jsonl").write_text("\n".join(map(json.dumps, [*messages, foreign])), encoding="utf-8")
            sample = spark.createDataFrame([(str(i), text) for i, text in enumerate(COMMENTS)], ["event_id", "text"])
            for version, path in MODEL_PATHS.items():
                model = PipelineModel.load(str(path))
                local = spark.readStream.text(str(inbox))
                sink = root / version
                query = (score(model, local, version).writeStream.format("parquet")
                         .option("checkpointLocation", str(sink / "checkpoint")).trigger(availableNow=True)
                         .start(str(sink / "data")))
                try:
                    assert query.awaitTermination(75), f"Le micro-lot {version} n'a pas terminé"
                finally:
                    if query.isActive:
                        query.stop()
                actual = spark.read.parquet(str(sink / "data")).collect()
                predictions = model.transform(model_input(sample, version))
                expected = {
                    row.event_id: row.score for row in predictions.select(
                        "event_id", vector_to_array("prob_any_toxic")[1].alias("score")
                    ).collect()
                }
                assert {row.event_id for row in actual} == set(expected)
                assert all(row.model_version == version and isclose(
                    row.toxicity_score, expected[row.event_id], abs_tol=1e-12
                ) for row in actual), actual
                print(f"{version}: même score hors ligne et en streaming, version exacte dans le résultat", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
