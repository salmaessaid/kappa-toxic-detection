"""Initialise Elasticsearch (index), NiFi (flow) et Kibana (dashboard)."""
import json, subprocess, sys, time
import requests

def wait(url, name, tries=60):
    for _ in range(tries):
        try:
            if requests.get(url, timeout=5).ok:
                return print(f"[ok] {name} disponible")
        except requests.RequestException:
            pass
        time.sleep(5)
    sys.exit(f"[erreur] {name} ne repond pas ({url})")

ES, KIBANA = "http://elasticsearch:9200", "http://kibana:5601"
wait(ES + "/_cluster/health", "Elasticsearch")
wait(KIBANA + "/api/status", "Kibana")

if requests.head(f"{ES}/toxicity-messages").status_code == 404:
    with open("elasticsearch/mapping.json") as f:
        requests.put(f"{ES}/toxicity-messages", json=json.load(f), timeout=30).raise_for_status()
    print("[ok] index toxicity-messages cree")
else:
    print("[ok] index toxicity-messages deja present")

dashboard = requests.get(f"{KIBANA}/api/saved_objects/dashboard/toxicity-dashboard", timeout=10)
if dashboard.status_code == 404:
    with open("kibana/dashboard.ndjson", "rb") as f:
        r = requests.post(f"{KIBANA}/api/saved_objects/_import", headers={"kbn-xsrf": "true"},
                          files={"file": ("dashboard.ndjson", f)}, timeout=60)
    result = r.json()
    if not r.ok or not result.get("success"):
        sys.exit(f"[erreur] import Kibana : {json.dumps(result)[:800]}")
    print("[ok] dashboard Kibana importe")
else:
    dashboard.raise_for_status()
    print("[ok] dashboard Kibana deja present, conserve")

subprocess.run([sys.executable, "nifi/setup_flow.py"], check=True)
