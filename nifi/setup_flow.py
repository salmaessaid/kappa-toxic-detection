"""Cree et demarre le flow de validation via l'API REST de NiFi (relancable sans doublon)."""
import time, requests

API = "http://nifi:8080/nifi-api"
GROUP = "toxicity-validation"
PKG = "org.apache.nifi.processors."

def call(method, path, **kw):
    r = requests.request(method, API + path, timeout=60, **kw)
    if not r.ok:
        raise SystemExit(f"NiFi {method} {path} : {r.status_code} {r.text}")
    return r.json()

def main():
    root = call("GET", "/flow/process-groups/root")["processGroupFlow"]
    for g in root["flow"]["processGroups"]:
        if g["component"]["name"] == GROUP:
            call("PUT", f"/flow/process-groups/{g['id']}", json={"id": g["id"], "state": "RUNNING"})
            return print("Flow NiFi deja present, redemarre")
    gid = call("POST", f"/process-groups/{root['id']}/process-groups",
               json={"revision": {"version": 0}, "component": {"name": GROUP}})["id"]
    bundles = {t["type"]: t["bundle"] for t in call("GET", "/flow/processor-types")["processorTypes"]}

    def processor(name, kind, props, terminate, y, x=0):
        return call("POST", f"/process-groups/{gid}/processors", json={"revision": {"version": 0}, "component": {
            "type": PKG + kind, "bundle": bundles[PKG + kind], "name": name, "position": {"x": x, "y": y},
            "config": {"properties": props, "autoTerminatedRelationships": terminate}}})["id"]

    def connect(a, b, rels):
        end = lambda i: {"id": i, "groupId": gid, "type": "PROCESSOR"}
        call("POST", f"/process-groups/{gid}/connections", json={"revision": {"version": 0}, "component": {
            "source": end(a), "destination": end(b), "selectedRelationships": rels}})

    kafka = {"bootstrap.servers": "kafka:9092"}
    consume = processor("1-Lire messages_raw", "kafka.pubsub.ConsumeKafka_2_6",
        {**kafka, "topic": "messages_raw", "group.id": "nifi-validator", "auto.offset.reset": "earliest"}, [], 0)
    extract = processor("2-Verifier JSON", "standard.EvaluateJsonPath",
        {"Destination": "flowfile-attribute", **{f: f"$.{f}" for f in
         ["event_id", "timestamp", "user_id", "source", "lang", "text"]}}, [], 220)
    nonempty = [f"${{{f}:trim():isEmpty():not()}}" for f in ["event_id", "user_id", "source", "text"]]
    rules = nonempty + [r"${timestamp:matches('\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z')}",
                        "${lang:equals('en')}", "${text:length():le(5000)}"]
    expr = rules[0]
    for rule in rules[1:]:
        expr = expr[:-1] + f":and({rule})}}"
    route = processor("3-Champs obligatoires", "standard.RouteOnAttribute", {"valid": expr}, [], 440)
    pub = lambda name, topic, x: processor(name, "kafka.pubsub.PublishKafka_2_6",
        {**kafka, "topic": topic, "use-transactions": "false", "acks": "all"}, ["success"], 700, x)
    ok = pub("4-Publier messages_valid", "messages_valid", -300)
    ko = pub("5-Publier messages_rejected", "messages_rejected", 300)
    connect(consume, extract, ["success"])
    connect(extract, route, ["matched"])
    connect(extract, ko, ["unmatched", "failure"])
    connect(route, ok, ["valid"])
    connect(route, ko, ["unmatched"])
    # En cas d'echec de publication, NiFi reessaie
    connect(ok, ok, ["failure"])
    connect(ko, ko, ["failure"])
    time.sleep(5)
    for p in call("GET", f"/process-groups/{gid}/processors")["processors"]:
        errors = p["component"].get("validationErrors")
        if errors:
            raise SystemExit(f"{p['component']['name']} invalide : {errors}")
    call("PUT", f"/flow/process-groups/{gid}", json={"id": gid, "state": "RUNNING"})
    print("Flow NiFi cree et demarre")

if __name__ == "__main__":
    main()
