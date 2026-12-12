"""Test de bout en bout : Producer -> Kafka -> NiFi -> Kafka -> Spark -> Elasticsearch."""
import json, sys, time, uuid
import requests
from kafka import KafkaConsumer, KafkaProducer
sys.path.insert(0, "kafka")
from producer import event

run = uuid.uuid4().hex[:8]
good = {f"e2e-{run}-clean": "Thank you so much, this was really helpful and kind.",
        f"e2e-{run}-toxic": "You are a stupid idiot and a worthless moron, shut up."}
bad = [f"not json at all {run}",
       json.dumps({"event_id": f"e2e-{run}-missing"}),
       json.dumps({**event("x", f"e2e-{run}-blank"), "text": "   "})]

kp = KafkaProducer(bootstrap_servers="kafka:9092", acks="all")
for eid, text in good.items():
    kp.send("messages_raw", json.dumps(event(text, eid)).encode())
for payload in bad:
    kp.send("messages_raw", payload.encode())
kp.flush()
print(f"{len(good)} messages valides et {len(bad)} invalides envoyes (run {run})")

failures, found = [], {}
deadline = time.time() + 150
while time.time() < deadline and len(found) < len(good):
    time.sleep(5)
    for eid in good:
        r = requests.get(f"http://elasticsearch:9200/toxicity-messages/_doc/{eid}", timeout=10)
        if r.status_code == 200:
            found[eid] = r.json()["_source"]
for eid in good:
    if eid not in found:
        failures.append(f"{eid} absent d'Elasticsearch (NiFi, Spark ou le modele ne repondent pas ?)")
if found.get(f"e2e-{run}-clean", {}).get("label") == "toxic":
    failures.append("le message bienveillant est classe toxique")
if found.get(f"e2e-{run}-toxic", {}).get("label") == "non_toxic":
    failures.append("le message insultant est classe non toxique")
for eid, doc in found.items():
    print(f"  {eid}: {doc['label']} (score {doc['toxicity_score']:.2f}) {doc['categories']}")

consumer = KafkaConsumer("messages_rejected", bootstrap_servers="kafka:9092", auto_offset_reset="earliest",
                         consumer_timeout_ms=15000, group_id=None)
rejected = [m.value.decode(errors="replace") for m in consumer]
for marker in (f"not json at all {run}", f"e2e-{run}-missing", f"e2e-{run}-blank"):
    if not any(marker in m for m in rejected):
        failures.append(f"message invalide '{marker}' absent de messages_rejected")
for eid in [f"e2e-{run}-missing", f"e2e-{run}-blank"]:
    if requests.get(f"http://elasticsearch:9200/toxicity-messages/_doc/{eid}", timeout=10).status_code == 200:
        failures.append(f"{eid} (invalide) a ete indexe")

if failures:
    print("\nECHEC :"); [print(" -", f) for f in failures]; sys.exit(1)
print("\nSUCCES : le pipeline complet fonctionne, messages invalides rejetes.")
