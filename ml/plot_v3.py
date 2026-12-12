"""Génère le graphique de comparaison à partir des mesures réalisées."""
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import PercentFormatter

METRICS = Path("models/toxicity_v3-study/evaluation.json")
OUTPUT = Path("docs/toxicity-v3-comparison.png")
COLORS = {"v1": "#365778", "v2": "#8451A9", "v3": "#06796E"}
F1_ROWS = {
    "any_toxic": "Toxicité globale",
    "macro": "Macro-F1 · 6 catégories",
    "toxic": "Toxic",
    "severe_toxic": "Severe toxic",
    "obscene": "Obscene",
    "threat": "Threat",
    "insult": "Insult",
    "identity_hate": "Identity hate",
}


def compare(ax, models, categories, metric, title):
    for i, (version, color) in enumerate(COLORS.items()):
        result = models[version]
        values = [
            result["macro_f1"] if category == "macro" else result["categories"][category][metric]
            for category in categories
        ]
        bars = ax.barh(
            [pos + (i - 1) * .23 for pos in range(len(categories))],
            values, height=.20, label=version.upper(), color=color, zorder=3,
        )
        labels = [f"{value * 100:.1f} %".replace(".", ",") for value in values]
        ax.bar_label(bars, labels, padding=4, fontsize=8, color="#22334D")
    ax.set_title(title, loc="left", color="#22334D", weight="bold", pad=12)
    ax.set_yticks(range(len(categories)), list(categories.values()))
    ax.invert_yaxis()
    ax.xaxis.set_major_formatter(PercentFormatter(xmax=1, decimals=0))
    ax.set_xlim(0, .85)
    ax.tick_params(length=0, colors="#22334D")
    ax.grid(axis="x", color="#DEE4ED", linewidth=.8, zorder=0)
    for spine in ax.spines.values():
        spine.set_visible(False)


def main():
    result = json.loads(METRICS.read_text(encoding="utf-8"))["datasets"]["historical"]
    fig = plt.figure(figsize=(13.6, 6.7), facecolor="#F6F8FC")
    left, right = fig.subplots(1, 2, gridspec_kw={"width_ratios": [1.18, 1]})
    compare(left, result["models"], F1_ROWS, "f1", "F1 au seuil de chaque modèle")
    compare(
        right, result["models"], {key: F1_ROWS[key] for key in ("any_toxic", "threat", "identity_hate", "insult")},
        "pr_auc", "Aire sous la courbe précision-rappel",
    )
    handles, names = left.get_legend_handles_labels()
    fig.legend(handles, names, ncol=3, loc="upper right", bbox_to_anchor=(.968, .93), frameon=False)
    fig.text(.06, .94, "Détection de toxicité — comparaison V1, V2 et V3", fontsize=18, weight="bold", color="#22334D")
    rows = f"{result['rows']:,}".replace(",", " ")
    fig.text(.06, .895, f"Test historique Jigsaw · {rows} commentaires", fontsize=11, color="#51617B")
    fig.subplots_adjust(left=.16, right=.94, top=.79, bottom=.09, wspace=.56)
    fig.savefig(OUTPUT, dpi=170, facecolor=fig.get_facecolor())
    plt.close(fig)
    print(OUTPUT)


if __name__ == "__main__":
    main()
