"""Accuracy, precision, rappel, F1 et matrice de confusion sur le jeu de test."""
import json, os
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from preprocess import TARGETS

OUT = os.getenv("PREPARED_DIR", "data/prepared")
MODEL = os.getenv("MODEL_DIR", "models/toxicity")

def main():
    spark = SparkSession.builder.appName("evaluate").master("local[2]").config("spark.driver.memory", "3g").getOrCreate()
    pred = PipelineModel.load(MODEL).transform(spark.read.parquet(f"{OUT}/test")).cache()
    report = {}
    for t in TARGETS:
        m = {(int(r[t]), int(r[f"pred_{t}"])): r["count"] for r in pred.groupBy(t, f"pred_{t}").count().collect()}
        tn, fp, fn, tp = (m.get(k, 0) for k in [(0, 0), (0, 1), (1, 0), (1, 1)])
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        report[t] = {"accuracy": (tp + tn) / max(1, tp + tn + fp + fn), "precision": precision,
                     "recall": recall, "f1": f1, "confusion": {"tn": tn, "fp": fp, "fn": fn, "tp": tp}}
        print(f"\n== {t} ==  acc={report[t]['accuracy']:.3f} precision={precision:.3f} rappel={recall:.3f} F1={f1:.3f}")
        print(f"              predit 0   predit 1\n  reel 0     {tn:9d}  {fp:9d}\n  reel 1     {fn:9d}  {tp:9d}")
    with open(f"{MODEL}-metrics.json", "w") as f:
        json.dump(report, f, indent=2)
    spark.stop()

if __name__ == "__main__":
    main()
