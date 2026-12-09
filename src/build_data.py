"""把 results/*.json + GeoJSON + 区域字典 合成 dashboard/data.js（可 file:// 直接打开）"""
import json, os, csv, io

BASE = os.environ.get("PROJECT_DIR", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RES = os.environ.get("RESULTS_DIR", os.path.join(BASE, "results"))
DASH = os.environ.get("DASH_DIR", os.path.join(BASE, "dashboard"))
ZDIR = os.environ.get("ZONE_DIR", os.path.join(os.path.expanduser("~"), "Downloads", "bigdata", "zones"))


def load(name, default=None):
    p = os.path.join(RES, name)
    if not os.path.exists(p):
        print("MISSING", name)
        return default
    return json.load(io.open(p, encoding="utf-8"))


lookup = {}
with io.open(os.path.join(ZDIR, "taxi_zone_lookup.csv"), encoding="utf-8") as f:
    for r in csv.DictReader(f):
        lookup[int(r["LocationID"])] = (r["Zone"].strip(), r["Borough"].strip())

ov = load("overview.json")
for z in ov["zones"]:
    z["name"], z["borough"] = lookup.get(z["id"], ("Unknown", "Unknown"))

gj = json.load(io.open(os.path.join(ZDIR, "zones.geojson"), encoding="utf-8"))

data = {
    "overview": ov,
    "kmeans": load("kmeans.json"),
    "gbdt": load("gbdt.json"),
    "fpgrowth": load("fpgrowth.json"),
    "pagerank": load("pagerank.json"),
    "geojson": gj,
}
out = os.path.join(DASH, "data.js")
with io.open(out, "w", encoding="utf-8") as f:
    f.write("window.DATA = ")
    json.dump(data, f, ensure_ascii=False)
    f.write(";\n")
print("WROTE", out, round(os.path.getsize(out) / 1e6, 2), "MB")
