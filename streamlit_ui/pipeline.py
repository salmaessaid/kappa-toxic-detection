"""Transport des commentaires et lecture des résultats du pipeline Kappa."""
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError
from langdetect.detector_factory import PROFILES_DIRECTORY, DetectorFactory
from langdetect.lang_detect_exception import LangDetectException
from urllib3.util import Timeout

from producer import event

ROOT = Path(__file__).resolve().parent
SCHEMA = json.loads((ROOT / "event.schema.json").read_text(encoding="utf-8"))
MAX_LENGTH = SCHEMA["properties"]["text"]["maxLength"]
WAIT_SECONDS = int(os.getenv("PREDICTION_TIMEOUT_SECONDS", "90"))
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
NIFI_URL = os.getenv("NIFI_URL", "http://nifi:8080")
SPARK_URL = os.getenv("SPARK_UI_URL", "http://spark-stream:4040")
KIBANA_URL = os.getenv("KIBANA_INTERNAL_URL", "http://kibana:5601")
DASHBOARD_URL = os.getenv(
    "KIBANA_DASHBOARD_URL", "http://localhost:5601/app/dashboards#/view/toxicity-dashboard"
)
INDEX = "toxicity-messages"
RAW_TOPIC = "messages_raw"
SOURCE = "streamlit"
HISTORY_LIMIT = 50
LANGUAGE_FACTORY = DetectorFactory()
LANGUAGE_FACTORY.load_profile(PROFILES_DIRECTORY)
LANGUAGE_FACTORY.seed = 0


class InvalidComment(ValueError):
    pass


def make_event(comment, user_id):
    if not comment.strip():
        raise InvalidComment("Saisissez un commentaire avant de lancer l’analyse.")
    # NiFi mesure la longueur avec les unités UTF-16 de Java.
    if len(comment.encode("utf-16-le")) // 2 > MAX_LENGTH:
        limit = f"{MAX_LENGTH:,}".replace(",", " ")
        raise InvalidComment(f"Le commentaire dépasse la limite de {limit} caractères.")
    try:
        detector = LANGUAGE_FACTORY.create()
        detector.append(comment)
        languages = detector.get_probabilities()
    except LangDetectException as exc:
        raise InvalidComment("La langue est indéterminée. Saisissez une phrase en anglais.") from exc
    if languages[0].lang != "en" and languages[0].prob >= 0.90:
        raise InvalidComment("Ce commentaire semble être dans une autre langue. Saisissez-le en anglais.")
    return event(comment, source=SOURCE, user_id=user_id)


def kafka_client():
    return KafkaProducer(
        bootstrap_servers=BROKER,
        acks="all",
        api_version=(2, 6),
        max_block_ms=4000,
        request_timeout_ms=4000,
    )


def publish(payload):
    producer = kafka_client()
    try:
        producer.send(
            RAW_TOPIC, key=payload["event_id"].encode(), value=json.dumps(payload).encode()
        ).get(timeout=6)
    finally:
        producer.close(timeout=0)


def wait_for_prediction(event_id):
    deadline = time.monotonic() + WAIT_SECONDS
    with requests.Session() as session:
        while (remaining := deadline - time.monotonic()) > 0:
            response = session.get(
                f"{ES_URL}/{INDEX}/_doc/{event_id}", timeout=Timeout(total=min(remaining, 3))
            )
            if response.status_code != 404:
                response.raise_for_status()
                return response.json()["_source"]
            if response.json().get("found") is not False:
                response.raise_for_status()
            time.sleep(max(0, min(1.0, deadline - time.monotonic())))
    return None


def read_overview():
    response = requests.post(
        f"{ES_URL}/{INDEX}/_search",
        json={
            "size": 0,
            "track_total_hits": True,
            "aggs": {
                "labels": {"terms": {"field": "label", "size": 2}},
                "interface": {
                    "filter": {"term": {"source": SOURCE}},
                    "aggs": {
                        "history": {
                            "top_hits": {
                                "size": HISTORY_LIMIT,
                                "sort": [{"timestamp": "desc"}, {"event_id": "asc"}],
                            }
                        }
                    },
                },
            },
        },
        timeout=4,
    )
    response.raise_for_status()
    data = response.json()
    aggregations = data["aggregations"]
    labels = {row["key"]: row["doc_count"] for row in aggregations["labels"]["buckets"]}
    history = [hit["_source"] for hit in aggregations["interface"]["history"]["hits"]["hits"]]
    return data["hits"]["total"]["value"], labels, history


def kafka_available():
    try:
        producer = kafka_client()
        try:
            return bool(producer.partitions_for(RAW_TOPIC))
        finally:
            producer.close(timeout=0)
    except KafkaError:
        return False


def http_available(url):
    try:
        return requests.get(url, timeout=2).ok
    except requests.RequestException:
        return False


def service_status():
    endpoints = {
        "NiFi": f"{NIFI_URL}/nifi-api/system-diagnostics",
        "Spark UI": f"{SPARK_URL}/api/v1/applications",
        "Elasticsearch": f"{ES_URL}/_cluster/health",
        "Kibana": f"{KIBANA_URL}/api/status",
    }
    with ThreadPoolExecutor(max_workers=5) as pool:
        kafka = pool.submit(kafka_available)
        checks = pool.map(http_available, endpoints.values())
        return {"Kafka": kafka.result(), **dict(zip(endpoints, checks))}
