"""Chemins des modèles sauvegardés et adaptation des données à leur entrée."""
from pathlib import Path

from preprocess import clean

MODEL_PATHS = {version: Path("models") / f"toxicity_{version}" for version in ("v1", "v2", "v3")}


def model_input(df, version):
    if version == "v3":
        return df
    return clean(df, "text")
