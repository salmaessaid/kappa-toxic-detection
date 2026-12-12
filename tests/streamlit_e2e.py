"""Test d'intégration Streamlit à exécuter dans le conteneur, avec la pile active."""
import argparse
import json
import time
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import requests
from kafka import KafkaConsumer, TopicPartition
from streamlit.testing.v1 import AppTest

import pipeline


def assert_ui(app):
    assert not app.exception, app.exception


def button(app, label):
    return next(item for item in app.button if item.label == label)


def submit(app, text):
    app.text_area[0].set_value(text)
    button(app, "Analyser le commentaire").click().run()
    assert_ui(app)


def trace_events(consumer, partitions, user_id):
    ends = consumer.end_offsets(partitions)
    events = {part.topic: [] for part in partitions}
    deadline = time.monotonic() + 15
    while any(consumer.position(part) < ends[part] for part in partitions):
        assert time.monotonic() < deadline, "Lecture des offsets Kafka incomplète"
        for part, records in consumer.poll(timeout_ms=500).items():
            for record in records:
                if record.offset >= ends[part]:
                    continue
                try:
                    payload = json.loads(record.value)
                except (UnicodeError, ValueError):
                    continue
                if isinstance(payload, dict) and payload.get("user_id") == user_id:
                    events[part.topic].append(payload["event_id"])
    return events


def verify_kibana(ids):
    def saved_object(path):
        response = requests.get(f"{pipeline.KIBANA_URL}/api/saved_objects/{path}", timeout=10)
        response.raise_for_status()
        return response.json()

    dashboard = saved_object("dashboard/toxicity-dashboard")
    assert any(ref["id"] == "s-last" for ref in dashboard["references"])
    recent = saved_object("search/s-last")
    assert any(ref["id"] == "toxicity-index" for ref in recent["references"])
    data_view = saved_object("index-pattern/toxicity-index")["attributes"]
    assert data_view["title"] == pipeline.INDEX and data_view["timeFieldName"] == "timestamp"

    query = {"query": {"bool": {"filter": [
        {"ids": {"values": sorted(ids)}}, {"range": {"timestamp": {"gte": "now-1h", "lte": "now"}}}
    ]}}}
    deadline = time.monotonic() + 12
    while True:
        response = requests.post(
            f"{pipeline.KIBANA_URL}/api/console/proxy",
            params={"path": f"{pipeline.INDEX}/_search", "method": "POST"},
            headers={"kbn-xsrf": "true"},
            json=query,
            timeout=10,
        )
        response.raise_for_status()
        found = {hit["_id"] for hit in response.json()["hits"]["hits"]}
        if found == ids:
            break
        assert time.monotonic() < deadline, (found, ids)
        time.sleep(1)
    print("Kibana : panneau Derniers messages et quatre événements visibles sur sa vue de données", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-model", choices=("v1", "v2", "v3"))
    args = parser.parse_args()
    app = AppTest.from_file(str(Path(pipeline.__file__).with_name("app.py")), default_timeout=115).run()
    assert_ui(app)
    user_id = app.session_state.user_id
    topics = (pipeline.RAW_TOPIC, "messages_valid", "messages_rejected")
    with closing(KafkaConsumer(
        bootstrap_servers=pipeline.BROKER, api_version=(2, 6), group_id=None, enable_auto_commit=False
    )) as consumer:
        partitions = [TopicPartition(topic, part) for topic in topics for part in consumer.partitions_for_topic(topic)]
        consumer.assign(partitions)
        for partition, offset in consumer.end_offsets(partitions).items():
            consumer.seek(partition, offset)

        cases = {
            "vide": ("   ", "Saisissez un commentaire"),
            "trop long": ("English words. " * 400, "dépasse la limite"),
            "non anglais": ("Merci beaucoup pour votre aide, votre explication était très claire.", "autre langue"),
        }
        for name, (comment, expected) in cases.items():
            submit(app, comment)
            assert any(expected in warning.value for warning in app.warning), app.warning
            assert app.session_state.result is None and app.session_state.pending_id is None
            print(f"{name} : rejet dans l’interface", flush=True)

        docs = []
        for label in ("Bienveillant", "Insultant", "Menaçant"):
            button(app, label).click().run()
            comment = app.text_area[0].value
            submit(app, comment)
            doc = app.session_state.result
            assert doc and doc["text"] == comment and doc["source"] == pipeline.SOURCE, app.error
            assert doc["label"] in ("toxic", "non_toxic") and 0 <= doc["toxicity_score"] <= 1
            assert doc["categories"]
            docs.append(doc)
            print(f"{label} : {doc['event_id']} {doc['label']} {doc['toxicity_score']:.6f} {doc['categories']}", flush=True)

        with patch.object(pipeline, "ES_URL", "http://127.0.0.1:1"):
            submit(app, "Thank you for explaining this second example in more detail.")
            assert any("Impossible de lire la prédiction" in error.value for error in app.error)
            assert app.session_state.result is None
            pending = app.session_state.pending_id
            assert pending
        button(app, "Rechercher le résultat").click().run()
        assert_ui(app)
        assert app.session_state.result["event_id"] == pending
        docs.append(app.session_state.result)
        print(f"Elasticsearch inaccessible à Streamlit : erreur puis récupération de {pending}", flush=True)

        ids = {doc["event_id"] for doc in docs}
        assert len(ids) == len(docs)
        if args.expected_model:
            assert all(doc.get("model_version") == args.expected_model for doc in docs)
        events = trace_events(consumer, partitions, user_id)
        for topic in topics[:2]:
            assert sorted(events[topic]) == sorted(ids), events
        assert not events["messages_rejected"], events
        print(f"{len(ids)} événements uniques dans messages_raw et messages_valid ; aucun rejet NiFi", flush=True)

    verify_kibana(ids)
    button(app, "Actualiser l’historique").click().run()
    assert_ui(app)
    history = app.dataframe[0].value
    assert {doc["text"] for doc in docs} <= set(history["Commentaire"])
    if args.expected_model:
        current = history[history["Commentaire"].isin({doc["text"] for doc in docs})]
        assert all(current.groupby("Commentaire")["Modèle"].apply(
            lambda versions: args.expected_model.upper() in set(versions)
        ))
    assert len(app.metric) == 3
    print("Historique et statistiques affichés", flush=True)

    app.session_state.pending_id = str(uuid4())
    app.session_state.result = None
    with patch.object(pipeline, "WAIT_SECONDS", 1):
        button_label = "Rechercher le résultat"
        app.run()
        button(app, button_label).click().run()
    assert_ui(app)
    assert any("Aucune prédiction reçue" in warning.value for warning in app.warning)
    assert app.session_state.result is None
    print("Délai maximal : avertissement et identifiant conservé", flush=True)


if __name__ == "__main__":
    main()
