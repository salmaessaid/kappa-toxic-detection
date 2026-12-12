"""Pipeline Spark ML : TF-IDF partage + une regression logistique par categorie."""
import math, os
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import HashingTF, IDF, RegexTokenizer, StopWordsRemover
from pyspark.sql import SparkSession, functions as F
from preprocess import TARGETS

OUT = os.getenv("PREPARED_DIR", "data/prepared")
MODEL = os.getenv("MODEL_DIR", "models/toxicity")

def main():
    spark = SparkSession.builder.appName("train").master("local[2]").config("spark.driver.memory", "3g").getOrCreate()
    train = spark.read.parquet(f"{OUT}/train")
    total = train.count()
    stages = [RegexTokenizer(inputCol="clean_text", outputCol="words", pattern=r"\s+"),
              StopWordsRemover(inputCol="words", outputCol="filtered"),
              HashingTF(inputCol="filtered", outputCol="tf", numFeatures=1 << 16),
              IDF(inputCol="tf", outputCol="features", minDocFreq=2)]
    for t in TARGETS:
        pos = train.filter(F.col(t) == 1).count()
        if pos == 0 or pos == total:
            raise SystemExit(f"Une seule classe pour {t} : verifiez le dataset")
        # Poids modere pour compenser le desequilibre des classes
        weight = math.sqrt((total - pos) / pos)
        train = train.withColumn(f"w_{t}", F.when(F.col(t) == 1, weight).otherwise(1.0))
        stages.append(LogisticRegression(featuresCol="features", labelCol=t, weightCol=f"w_{t}",
            predictionCol=f"pred_{t}", probabilityCol=f"prob_{t}", rawPredictionCol=f"raw_{t}",
            maxIter=30, regParam=0.05))
    Pipeline(stages=stages).fit(train.cache()).write().overwrite().save(MODEL)
    print(f"Modele sauvegarde dans {MODEL} ({total} exemples d'entrainement)")
    spark.stop()

if __name__ == "__main__":
    main()
