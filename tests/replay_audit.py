"""Audit avant/après d'un rejeu Kappa via des lectures Kafka et Elasticsearch."""
import argparse
import hashlib
import json
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

from elasticsearch import Elasticsearch, helpers
from kafka import KafkaConsumer, TopicPartition

from splits_v3 import write_json

EVIDENCE = Path("models/toxicity_v3-study")
BASELINE = EVIDENCE / "deployment-before.json"
REPORT = EVIDENCE / "deployment-replay.json"
TOPIC = "messages_valid"
INDEX = "toxicity-messages"


def kafka_snapshot():
    with closing(KafkaConsumer(bootstrap_servers="kafka:9092", api_version=(2, 6), group_id=None,
                               enable_auto_commit=False)) as consumer:
        partitions = [TopicPartition(TOPIC, p) for p in sorted(consumer.partitions_for_topic(TOPIC) or [])]
        if not partitions:
            raise RuntimeError(f"Topic absent : {TOPIC}")
        consumer.assign(partitions)
        starts, ends = consumer.beginning_offsets(partitions), consumer.end_offsets(partitions)
        for partition in partitions:
            consumer.seek(partition, starts[partition])
        records = {}
        deadline = time.monotonic() + 30
        while any(consumer.position(partition) < ends[partition] for partition in partitions):
            if time.monotonic() >= deadline:
                raise TimeoutError("Lecture incomplète des offsets Kafka réservés.")
            for partition, messages in consumer.poll(timeout_ms=500).items():
                for record in messages:
                    if record.offset < ends[partition]:
                        doc = json.loads(record.value)
                        records[f"{partition.partition}:{record.offset}"] = {
                            "id": doc["event_id"], "hash": hashlib.sha256(record.value).hexdigest(),
                        }
        offsets = {str(p.partition): [starts[p], ends[p]] for p in partitions}
    return offsets, records


def index_snapshot():
    fields = ["event_id", "model_version", "processed_at", "label", "categories", "toxicity_score"]
    with Elasticsearch("http://elasticsearch:9200", request_timeout=15) as es:
        hits = helpers.scan(es, index=INDEX, query={"query": {"match_all": {}}, "_source": fields})
        return {hit["_id"]: hit["_source"] for hit in hits}


def verify(before, after, version):
    old_docs, docs = before["documents"], after["documents"]
    old_kafka, kafka = before["kafka_records"], after["kafka_records"]
    kafka_ids = {record["id"] for record in old_kafka.values()}
    old_replayable = kafka_ids & old_docs.keys()
    outside = old_docs.keys() - kafka_ids
    modified = [eid for eid in old_replayable if docs.get(eid, {}).get("processed_at") != old_docs[eid].get("processed_at")]
    updated = [eid for eid in modified if docs.get(eid, {}).get("model_version") == version]
    duplicates = sorted(key for key, count in Counter(doc.get("event_id") for doc in docs.values()).items()
                        if key is not None and count > 1)
    report = {
        "version": version,
        "kafka_offsets_before": before["kafka_offsets"], "kafka_offsets_after": after["kafka_offsets"],
        "kafka_records_before": len(old_kafka), "kafka_records_after": len(kafka),
        "kafka_unique_ids": len(kafka_ids),
        "kafka_records_missing_or_changed": sum(kafka.get(key) != record for key, record in old_kafka.items()),
        "documents_before": len(old_docs), "documents_after": len(docs),
        "document_versions_before": dict(Counter(doc.get("model_version", "legacy") for doc in old_docs.values())),
        "document_versions_after": dict(Counter(doc.get("model_version", "legacy") for doc in docs.values())),
        "documents_missing": sorted(old_docs.keys() - docs.keys()),
        "old_documents_replayable": len(old_replayable),
        "old_documents_updated": len(updated),
        "old_scores_changed": sum(old_docs[key]["toxicity_score"] != docs[key]["toxicity_score"] for key in updated),
        "old_labels_changed": sum(old_docs[key]["label"] != docs[key]["label"] for key in updated),
        "old_documents_outside_replay": len(outside),
        "old_unreplayable_documents_changed": sorted(eid for eid in outside if docs.get(eid) != old_docs[eid]),
        "kafka_events_without_expected_version": sorted(eid for eid in kafka_ids if docs.get(eid, {}).get("model_version") != version),
        "duplicate_event_ids": duplicates,
        "documents_with_unmatched_id": sorted(key for key, doc in docs.items() if doc.get("event_id") != key),
    }
    failures = [
        "kafka_records_missing_or_changed", "documents_missing", "old_unreplayable_documents_changed",
        "kafka_events_without_expected_version", "duplicate_event_ids", "documents_with_unmatched_id",
    ]
    report["passed"] = not any(report[key] for key in failures) and len(updated) == len(old_replayable)
    write_json(REPORT, report)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if not report["passed"]:
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("baseline", "verify"))
    parser.add_argument("--version", choices=("v1", "v2", "v3"), default="v3")
    args = parser.parse_args()
    offsets, records = kafka_snapshot()
    docs = index_snapshot()
    snapshot = {"kafka_offsets": offsets, "kafka_records": records, "documents": docs}
    if args.step == "baseline":
        if not records or not docs:
            raise SystemExit("Le topic et l’index doivent contenir des données avant cet audit.")
        write_json(BASELINE, snapshot)
        print(f"Avant rejeu : {len(records)} enregistrements Kafka ; {len(docs)} documents Elasticsearch.")
    else:
        verify(json.loads(BASELINE.read_text(encoding="utf-8")), snapshot, args.version)


if __name__ == "__main__":
    main()
