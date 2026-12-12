"""Verifie train.csv, nettoie, cree l'etiquette binaire et separe train/test (80/20)."""
import os
from pyspark.sql import SparkSession, functions as F
from preprocess import LABELS, clean

CSV = os.getenv("TRAIN_CSV", "data/train.csv")
OUT = os.getenv("PREPARED_DIR", "data/prepared")

def main():
    if not os.path.exists(CSV):
        raise SystemExit(f"Fichier introuvable : {CSV} (voir README, section Dataset)")
    spark = SparkSession.builder.appName("prepare").master("local[2]").config("spark.driver.memory", "2g").getOrCreate()
    df = spark.read.csv(CSV, header=True, multiLine=True, quote='"', escape='"')
    missing = {"id", "comment_text", *LABELS} - set(df.columns)
    if missing:
        raise SystemExit(f"Colonnes manquantes : {missing}")
    for label in LABELS:
        df = df.withColumn(label, F.col(label).cast("double"))
    df = df.dropna(subset=LABELS + ["comment_text"])
    df = df.withColumn("any_toxic", F.greatest(*LABELS))
    df = clean(df, "comment_text").filter("clean_text != ''")
    train, test = df.randomSplit([0.8, 0.2], seed=42)
    train.write.mode("overwrite").parquet(f"{OUT}/train")
    test.write.mode("overwrite").parquet(f"{OUT}/test")
    df.groupBy("any_toxic").count().show()
    spark.stop()

if __name__ == "__main__":
    main()
