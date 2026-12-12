"""Genere dashboard.ndjson."""
import json
IDX = "toxicity-index"
ref = [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": IDX}]
def source(q=""):
    return {"searchSourceJSON": json.dumps({"query": {"query": q, "language": "kuery"}, "filter": [],
            "indexRefName": ref[0]["name"]})}
def obj(kind, oid, attrs, refs, version):
    return {"type": kind, "id": oid, "attributes": attrs, "references": refs,
            "coreMigrationVersion": "8.8.0", "typeMigrationVersion": version}
def vis(oid, title, vtype, aggs, params, q=""):
    return obj("visualization", oid, {"title": title, "version": 1, "uiStateJSON": "{}",
        "visState": json.dumps({"title": title, "type": vtype, "params": params, "aggs": aggs}),
        "kibanaSavedObjectMeta": source(q)}, ref, "8.5.0")
def agg(i, kind, schema="metric", **p):
    return {"id": str(i), "enabled": True, "type": kind, "schema": schema, "params": p}
METRIC = {"addTooltip": True, "addLegend": False, "type": "metric", "metric": {"colorSchema": "Green to Red",
          "metricColorMode": "None", "colorsRange": [{"from": 0, "to": 1000000}], "labels": {"show": True},
          "style": {"fontSize": 48}, "useRanges": False, "percentageMode": False}}
PIE = {"type": "pie", "addTooltip": True, "addLegend": True, "isDonut": True, "legendPosition": "right"}
hist = [agg(1, "count"), agg(2, "date_histogram", "segment", field="timestamp", interval="auto", min_doc_count=1),
        agg(3, "terms", "group", field="label", size=2, order="desc", orderBy="1")]

objects = [
  obj("index-pattern", IDX, {"title": "toxicity-messages", "timeFieldName": "timestamp",
      "fieldFormatMap": json.dumps({"is_toxic": {"id": "number", "params": {"pattern": "0.[0]"}}}),
      "runtimeFieldMap": json.dumps({"toxic_pct": {"type": "double",
          "script": {"source": "emit(doc['is_toxic'].value * 100.0)"}}})}, [], "8.0.0"),
  vis("v-total", "Messages analyses", "metric", [agg(1, "count")], METRIC),
  vis("v-toxic", "Messages toxiques", "metric", [agg(1, "count")], METRIC, "label : toxic"),
  vis("v-clean", "Messages non toxiques", "metric", [agg(1, "count")], METRIC, "label : non_toxic"),
  vis("v-rate", "Toxicite (%)", "metric", [agg(1, "avg", field="toxic_pct")], METRIC),
  vis("v-time", "Evolution temporelle", "histogram", hist, {"type": "histogram", "addTooltip": True,
      "addLegend": True, "legendPosition": "right"}),
  vis("v-cat", "Categories predites", "pie", [agg(1, "count"),
      agg(2, "terms", "segment", field="categories", size=10, order="desc", orderBy="1")], PIE),
  obj("search", "s-last", {"title": "Derniers messages", "columns": ["text", "label", "categories", "toxicity_score"],
      "sort": [["timestamp", "desc"]], "kibanaSavedObjectMeta": source()}, ref, "8.0.0"),
]
layout = [("v-total",0,0,12,8), ("v-toxic",12,0,12,8), ("v-clean",24,0,12,8), ("v-rate",36,0,12,8),
          ("v-time",0,8,30,14), ("v-cat",30,8,18,14), ("s-last",0,22,48,16)]
panels, refs = [], []
for i, (oid, x, y, w, h) in enumerate(layout):
    kind = "search" if oid.startswith("s-") else "visualization"
    panels.append({"type": kind, "panelIndex": str(i), "panelRefName": f"panel_{i}", "embeddableConfig": {},
                   "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)}})
    refs.append({"name": f"{i}:panel_{i}", "type": kind, "id": oid})
objects.append(obj("dashboard", "toxicity-dashboard", {"title": "Toxicite en temps reel",
    "panelsJSON": json.dumps(panels), "optionsJSON": "{}", "timeRestore": True, "timeFrom": "now-1h",
    "timeTo": "now", "refreshInterval": {"pause": False, "value": 5000},
    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
    refs, "8.9.0"))
with open("kibana/dashboard.ndjson", "w") as f:
    f.writelines(json.dumps(o) + "\n" for o in objects)
