"""Nettoyage partage par l'entrainement et le streaming (memes regles partout)."""
from pyspark.sql import functions as F

LABELS = ["toxic", "severe_toxic", "obscene", "threat", "insult", "identity_hate"]
TARGETS = ["any_toxic"] + LABELS

def clean(df, source, target="clean_text"):
    c = F.lower(F.coalesce(F.col(source), F.lit("")))
    c = F.regexp_replace(c, r"https?://\S+|www\.\S+", " ")
    c = F.regexp_replace(c, r"\b\d{1,3}(\.\d{1,3}){3}\b", " ")
    c = F.regexp_replace(c, r"[^a-z' ]", " ")
    return df.withColumn(target, F.trim(F.regexp_replace(c, r"\s+", " ")))
