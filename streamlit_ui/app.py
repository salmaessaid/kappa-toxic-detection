from datetime import datetime
from html import escape
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import requests
import streamlit as st
from kafka.errors import KafkaError

import pipeline

TITLE = "Toxicity Detection — Real-Time Kappa Architecture"
EXAMPLES = {
    "Bienveillant": "Thank you for taking the time to explain this. Your advice was really helpful!",
    "Insultant": "You are a stupid idiot and a worthless moron, shut up.",
    "Menaçant": "I will find you and hurt you.",
}
LABELS = {"toxic": "Toxique", "non_toxic": "Non toxique"}
CATEGORIES = {
    "toxic": "Toxic",
    "severe_toxic": "Severe toxic",
    "obscene": "Obscene",
    "threat": "Threat",
    "insult": "Insult",
    "identity_hate": "Identity hate",
    "clean": "Clean",
    "unspecified": "Unspecified",
}
PARIS = ZoneInfo("Europe/Paris")


@st.cache_data(ttl=30, show_spinner=False)
def cached_status():
    return pipeline.service_status()


def render_sidebar():
    with st.sidebar:
        st.header("État des services")
        if st.button("Actualiser les services et les données", use_container_width=True):
            cached_status.clear()
        for name, online in cached_status().items():
            color, status = ("green", "Disponible") if online else ("red", "Indisponible")
            st.markdown(f"**{name}** · :{color}-badge[{status}]")
        st.caption("Ces sondes vérifient l’accès aux services. Le traitement se confirme à la réception du résultat.")
        st.divider()
        st.link_button("Ouvrir le tableau de bord Kibana ↗", pipeline.DASHBOARD_URL, use_container_width=True)


def set_example(comment):
    st.session_state.comment = comment


def request_retry():
    st.session_state.retry_prediction = True


def analyze(submitted, comment, retry):
    if submitted:
        st.session_state.result = None
        try:
            payload = pipeline.make_event(comment, st.session_state.user_id)
        except pipeline.InvalidComment as exc:
            st.warning(str(exc))
            return
        st.session_state.pending_id = payload["event_id"]
        try:
            with st.spinner("Publication du commentaire dans Kafka…"):
                pipeline.publish(payload)
        except KafkaError:
            st.error("Kafka est indisponible ou n’a pas confirmé l’envoi. Vérifiez les services et recherchez le résultat avec l’identifiant ci-dessous.")
            return
    elif not retry:
        return

    try:
        with st.spinner("En attente du traitement NiFi et Spark puis de l’indexation dans Elasticsearch…"):
            doc = pipeline.wait_for_prediction(st.session_state.pending_id)
    except requests.RequestException:
        st.error("Impossible de lire la prédiction dans Elasticsearch. Vérifiez le service, puis recherchez le résultat.")
        return
    if doc is None:
        st.warning(f"Aucune prédiction reçue après {pipeline.WAIT_SECONDS} s. Vérifiez NiFi et Spark, puis recherchez le résultat.")
        return
    st.session_state.result = doc
    st.session_state.pending_id = None


def render_result():
    doc = st.session_state.result
    if doc is None:
        if st.session_state.pending_id:
            st.caption("Identifiant à rechercher")
            st.code(st.session_state.pending_id, language=None)
        else:
            st.info("Le résultat de la prochaine analyse s’affichera ici.")
        return

    css_class = "toxic" if doc["label"] == "toxic" else "clean"
    label = LABELS[doc["label"]]
    score = doc["toxicity_score"]
    displayed_score = f"{score:.3f}".replace(".", ",")
    version = doc.get("model_version")
    model_caption = f"Prédiction du modèle {version.upper()}" if version else "Version du modèle non enregistrée"
    st.html(
        f'<div class="result-card {css_class}">'
        f'<p>{escape(model_caption)}</p><h3>{label}</h3></div>'
    )
    st.progress(float(score), text=f"**Score de toxicité** · {displayed_score} / 1")
    st.caption("Score du modèle de classification.")
    st.markdown("**Catégories prédites**")
    badges = "".join(
        f"<span>{escape(CATEGORIES.get(category, category))}</span>" for category in doc["categories"]
    )
    st.html(f'<div class="category-badges">{badges}</div>')
    st.caption("Commentaire analysé")
    st.text(doc["text"])
    with st.expander("Identifiant de l’événement"):
        st.code(doc["event_id"], language=None)


def render_overview(placeholder, history_tab):
    try:
        total, labels, history = pipeline.read_overview()
    except requests.RequestException:
        placeholder.warning("Les statistiques globales sont indisponibles. Vérifiez Elasticsearch et l’index toxicity-messages.")
        history_tab.info("L’historique sera accessible dès qu’Elasticsearch répondra.")
        return
    toxic = labels.get("toxic", 0)
    clean = labels.get("non_toxic", 0)
    with placeholder.container():
        cols = st.columns(3)
        for col, label, value in zip(cols, ("Analyses indexées", "Toxiques", "Non toxiques"), (total, toxic, clean)):
            col.metric(label, f"{value:,}".replace(",", " "), border=True)
        st.caption("Statistiques globales de l’index Elasticsearch, toutes sources confondues.")

    with history_tab:
        st.subheader("Historique des analyses")
        st.caption(f"Derniers {pipeline.HISTORY_LIMIT} commentaires envoyés depuis l’interface · heure de Paris")
        st.button("Actualiser l’historique")
        if not history:
            st.info("L’historique est vide. Analysez un premier commentaire depuis l’interface.")
            return
        rows = [
            {
                "Date": datetime.fromisoformat(doc["timestamp"]).astimezone(PARIS).strftime("%d/%m/%Y %H:%M:%S"),
                "Commentaire": doc["text"],
                "Label": LABELS[doc["label"]],
                "Modèle": (doc.get("model_version") or "").upper() or "Non renseigné",
                "Catégories": ", ".join(CATEGORIES.get(key, key) for key in doc["categories"]),
                "Score": doc["toxicity_score"],
            }
            for doc in history
        ]
        st.dataframe(
            rows,
            hide_index=True,
            use_container_width=True,
            column_config={
                "Commentaire": st.column_config.TextColumn(width="large"),
                "Score": st.column_config.NumberColumn(format="%.3f"),
            },
        )


def main():
    st.set_page_config(page_title=TITLE, page_icon="💬", layout="wide", initial_sidebar_state="auto")
    st.session_state.setdefault("user_id", f"ui-{uuid4().hex}")
    st.session_state.setdefault("pending_id", None)
    st.session_state.setdefault("result", None)
    st.html(Path(__file__).with_name("style.css"))
    st.html(
        f'<header class="kappa-hero"><h1>{TITLE}</h1>'
        '<p>Analysez un commentaire en anglais avec Spark ML et retrouvez sa prédiction '
        'en temps réel dans l’architecture Kappa.</p></header>'
    )
    overview = st.empty()
    analysis_tab, history_tab = st.tabs(["Nouvelle analyse", "Historique"])
    with analysis_tab:
        left, right = st.columns([1.12, 1], gap="medium")
        with left.container(border=True):
            st.subheader("Commentaire à analyser")
            st.caption("Choisir un exemple")
            for column, (label, sample) in zip(st.columns(3), EXAMPLES.items()):
                column.button(label, on_click=set_example, args=(sample,), use_container_width=True)
            with st.form("analysis", border=False):
                comment = st.text_area(
                    "Texte en anglais",
                    key="comment",
                    height=195,
                    placeholder="Write your comment in English…",
                    help="Limite de 5 000 caractères.",
                )
                submitted = st.form_submit_button(
                    "Analyser le commentaire", type="primary", use_container_width=True
                )

        with right.container(border=True):
            st.subheader("Résultat de l’analyse")
            retry = st.session_state.pop("retry_prediction", False)
            analyze(submitted, comment, retry)
            render_result()
            if st.session_state.pending_id:
                st.button("Rechercher le résultat", on_click=request_retry)
    render_overview(overview, history_tab)
    render_sidebar()


if __name__ == "__main__":
    main()
