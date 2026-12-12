"""Métriques binaires et choix des seuils à partir des scores Spark."""
import numpy as np
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from preprocess import LABELS, TARGETS


def collect_scores(predictions, targets=TARGETS, include_predictions=False):
    fields = [F.col(target) for target in targets]
    fields.extend(vector_to_array(F.col(f"prob_{target}"))[1] for target in targets)
    if include_predictions:
        fields.extend(F.col(f"pred_{target}") for target in targets)
    rows = predictions.select(*fields).collect()
    if not rows:
        raise ValueError("Le jeu à évaluer est vide.")
    return np.asarray(rows, dtype=np.float64).T


def rank_counts(labels, scores):
    order = np.argsort(-scores, kind="stable")
    ranked = scores[order]
    last = np.r_[np.flatnonzero(ranked[:-1] != ranked[1:]), len(ranked) - 1]
    tp = np.cumsum(labels[order])[last]
    return ranked[last], tp, (last + 1) - tp


def select_threshold(labels, scores):
    distinct, tp, fp = rank_counts(labels, scores)
    eligible = distinct > 0
    f1 = np.divide(2 * tp, labels.sum() + tp + fp, out=np.zeros_like(tp), where=(tp + fp + labels.sum()) > 0)
    # Pour des F1 égaux, le premier seuil correspond à moins de positifs prédits.
    best = int(np.argmax(np.where(eligible, f1, -1)))
    if not eligible[best] or not f1[best]:
        return 1.0
    next_score = distinct[best + 1] if best + 1 < len(distinct) else 0.0
    midpoint = float(next_score + (distinct[best] - next_score) / 2)
    return midpoint if midpoint < distinct[best] else float(next_score)


def classification_metrics(labels, predicted):
    correct_positive = (labels == 1) & (predicted == 1)
    tp = int(correct_positive.sum())
    fp = int(((labels == 0) & (predicted == 1)).sum())
    positives = int(labels.sum())
    negatives = len(labels) - positives
    fn, tn = positives - tp, negatives - fp
    precision = tp / (tp + fp) if tp + fp else 0.
    recall = tp / positives if positives else 0.
    f1 = 2 * tp / (2 * tp + fp + fn) if tp + fp + fn else 0.
    return {
        "accuracy": (tp + tn) / len(labels), "precision": precision, "recall": recall, "f1": f1,
        "confusion": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
    }


def binary_metrics(labels, scores, predicted):
    metrics = classification_metrics(labels, predicted)
    positives = int(labels.sum())
    negatives = len(labels) - positives
    pr_auc = roc_auc = None
    if positives and negatives:
        _, curve_tp, curve_fp = rank_counts(labels, scores)
        tpr = np.r_[0., curve_tp / positives]
        fpr = np.r_[0., curve_fp / negatives]
        pr = np.r_[1., curve_tp / (curve_tp + curve_fp)]
        pr_auc = float(np.trapz(pr, tpr))
        roc_auc = float(np.trapz(tpr, fpr))
    return {**metrics, "pr_auc": pr_auc, "roc_auc": roc_auc}


def report(categories):
    macro_f1 = sum(categories[label]["f1"] for label in LABELS) / len(LABELS)
    return {"macro_f1": macro_f1, "categories": categories}
