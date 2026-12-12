"""Telechargement via l'API Kaggle (regles de la competition a accepter au prealable)."""
import io, os, zipfile
if not os.getenv("KAGGLE_USERNAME") or not os.getenv("KAGGLE_KEY"):
    raise SystemExit("Renseignez KAGGLE_USERNAME et KAGGLE_KEY dans .env, ou telechargez a la main (README).")
from kaggle.api.kaggle_api_extended import KaggleApi

NAME = "jigsaw-toxic-comment-classification-challenge"
api = KaggleApi(); api.authenticate()
api.competition_download_files(NAME, path="data")
with zipfile.ZipFile(f"data/{NAME}.zip") as outer:
    for wanted in ("train.csv", "test.csv"):
        with zipfile.ZipFile(io.BytesIO(outer.read(wanted + ".zip"))) as inner:
            inner.extract(wanted, "data")
print("data/train.csv et data/test.csv prets")
