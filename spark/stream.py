"""Unique pipeline streaming : Kafka -> modele Spark ML -> Elasticsearch."""
import os
import re
from datetime import datetime, timezone
from elasticsearch import Elasticsearch, helpers
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from model_catalog import MODEL_PATHS, model_input
from preprocess import LABELS

SCHEMA = "event_id STRING, timestamp STRING, user_id STRING, source STRING, lang STRING, text STRING"
INDEX = "toxicity-messages"
ES_URL = "http://elasticsearch:9200"

def score(model, kafka_df, version):
    """Transforme les messages Kafka (colonne value) en documents notes."""
    df = kafka_df.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
    df = df.withColumn("event_time", F.to_timestamp("timestamp"))
    df = df.filter("event_id IS NOT NULL AND event_time IS NOT NULL AND length(trim(text)) > 0 AND lang = 'en'")
    out = model.transform(model_input(df, version))
    cats = F.array(*[F.when(F.col(f"pred_{l}") == 1, F.lit(l)) for l in LABELS])
    cats = F.filter(cats, lambda x: x.isNotNull())
    toxic = F.col("pred_any_toxic") == 1
    return out.select(
        "event_id", "timestamp", "user_id", "source", "lang", "text",
        F.lit(version).alias("model_version"),
        toxic.cast("int").alias("is_toxic"),
        F.when(toxic, "toxic").otherwise("non_toxic").alias("label"),
        F.when(~toxic, F.array(F.lit("clean"))).when(F.size(cats) > 0, cats)
         .otherwise(F.array(F.lit("unspecified"))).alias("categories"),
        vector_to_array("prob_any_toxic")[1].alias("toxicity_score"))

def write_es(batch, batch_id):
    now = datetime.now(timezone.utc).isoformat()
    # _id = event_id : un rejeu ne cree pas de doublons
    docs = ({"_index": INDEX, "_id": r["event_id"], "_source": {**r.asDict(), "processed_at": now}}
            for r in batch.toLocalIterator())
    with Elasticsearch(ES_URL, request_timeout=60, retry_on_timeout=True) as es:
        ok, _ = helpers.bulk(es, docs)
    print(f"batch {batch_id} : {ok} messages indexes")


def ensure_version_mapping():
    with Elasticsearch(ES_URL, request_timeout=15, retry_on_timeout=True) as es:
        fields = es.indices.get_mapping(index=INDEX)[INDEX]["mappings"].get("properties", {})
        if "model_version" not in fields:
            es.indices.put_mapping(index=INDEX, properties={"model_version": {"type": "keyword"}})


def main():
    version = os.getenv("TOXICITY_MODEL_VERSION", "v3")
    if version not in MODEL_PATHS:
        raise ValueError(f"Version de modèle invalide : {version}. Choix : v1, v2, v3.")
    checkpoint = os.getenv("TOXICITY_CHECKPOINT", "toxicity")
    replay = os.getenv("TOXICITY_REPLAY") == "1"
    if replay and not re.fullmatch(rf"replay-{version}-[0-9a-f]{{32}}", checkpoint):
        raise ValueError("Le rejeu nécessite un checkpoint dédié à la version sélectionnée.")
    spark = (SparkSession.builder.appName("toxicity-stream").master("local[2]")
             .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
             .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(str(MODEL_PATHS[version]))
    ensure_version_mapping()
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", "messages_valid").option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 500).load())
    writer = (score(model, source, version).writeStream.foreachBatch(write_es)
              .option("checkpointLocation", f"/checkpoints/{checkpoint}"))
    writer = writer.trigger(availableNow=True) if replay else writer.trigger(processingTime="5 seconds")
    query = writer.start()
    print(f"Modèle chargé : {version} ; checkpoint : {checkpoint}", flush=True)
    query.awaitTermination()

if __name__ == "__main__":
    main()
