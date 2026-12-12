"""Audit et séparation V3. Le test historique est réservé par identifiant et texte."""
import json
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import functions as F

from features_v3 import NORMALIZED, normalization
from preprocess import TARGETS, clean

HISTORICAL = Path("data/prepared")
PREPARED_V3 = Path("data/prepared_v3")
RUNS = Path("models/toxicity_v3-study")
SPLITS = {"train": "train_v2", "validation": "validation", "test": "test"}
KEYS = {"id": "id", "legacy": "clean_text", "v3": NORMALIZED}


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def with_keys(df):
    normalized = normalization().transform(clean(df, "text"))
    keys = F.array(*[F.concat(F.lit(f"{name}:"), F.sha2(F.col(column), 256)) for name, column in KEYS.items()])
    return normalized.withColumn("key", F.explode(keys)).select("id", "split", "key")


def overlaps(keys):
    return keys.groupBy("key").agg(F.collect_set("split").alias("splits")).filter(F.size("splits") > 1)


def summary(shared):
    report = {}
    for first, second in (("train", "validation"), ("train", "test"), ("validation", "test")):
        rows = (shared.filter(F.array_contains("splits", first) & F.array_contains("splits", second))
                .groupBy(F.substring_index("key", ":", 1).alias("kind")).count().collect())
        counts = {row.kind: row["count"] for row in rows}
        report[f"{first}/{second}"] = {name: counts.get(name, 0) for name in KEYS}
    return report


def prepare(spark):
    # Prépare sur des chemins V3 dédiés. Les Parquet historiques restent en lecture seule.
    inputs = {}
    for split, folder in SPLITS.items():
        raw = spark.read.parquet(str(HISTORICAL / folder)).withColumnRenamed("comment_text", "text")
        columns = ["id", "text"] if split == "test" else ["id", "text", *TARGETS]
        inputs[split] = raw.select(*columns).withColumn("split", F.lit(split))
    keys = with_keys(inputs["train"].select("id", "text", "split")
                     .unionByName(inputs["validation"].select("id", "text", "split"))
                     .unionByName(inputs["test"])).persist(StorageLevel.DISK_ONLY)
    shared = overlaps(keys).persist(StorageLevel.DISK_ONLY)
    before = summary(shared)
    eligible = {}
    for split, reserved in (("train", ["validation", "test"]), ("validation", ["test"])):
        blocked = shared.filter(F.arrays_overlap("splits", F.array(*map(F.lit, reserved)))).select("key")
        ids = keys.filter(F.col("split") == split).join(blocked, "key").select("id").distinct()
        eligible[split] = inputs[split].join(ids, "id", "left_anti")
    remaining = with_keys(eligible["train"].select("id", "text", "split")
                         .unionByName(eligible["validation"].select("id", "text", "split"))
                         .unionByName(inputs["test"]))
    after = summary(overlaps(remaining).persist(StorageLevel.DISK_ONLY))
    if any(value for counts in after.values() for value in counts.values()):
        raise RuntimeError(f"Chevauchements résiduels : {after}")
    counts = {split: frame.count() for split, frame in inputs.items()}
    kept = {"test": counts["test"]}
    for split, frame in eligible.items():
        path = PREPARED_V3 / split
        frame.drop("split").write.mode("overwrite").parquet(str(path))
        kept[split] = spark.read.parquet(str(path)).count()
    write_json(RUNS / "splits.json", {"historical": counts, "v3": kept, "overlap_before": before, "overlap_after": after})
    shared.unpersist()
    keys.unpersist()
    print(f"Historique : {counts} ; V3 : {kept} ; chevauchements : {before} → {after}", flush=True)
