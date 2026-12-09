"""taxi_zones (EPSG:2263) -> WGS84 质心 CSV + GeoJSON"""
import struct, zipfile, json, os, csv, math

BASE = os.path.expanduser("~/bigdata/data/tlc/zones")

# ---------- EPSG:2263 (NAD83 / New York Long Island ftUS) -> WGS84 ----------
A = 6378137.0
F = 1 / 298.257222101
E = math.sqrt(2 * F - F * F)
LAT1, LAT2, LAT0, LON0 = map(math.radians, (41.0333333333, 40.6666666667, 40.1666666667, -74.0))
FT = 0.3048006096012192
X0, Y0 = 300000.0, 0.0          # EPSG:2263 false easting/northing (m)


def _m(p): return math.cos(p) / math.sqrt(1 - E * E * math.sin(p) ** 2)
def _t(p):
    return math.tan(math.pi / 4 - p / 2) / ((1 - E * math.sin(p)) / (1 + E * math.sin(p))) ** (E / 2)


NN = (math.log(_m(LAT1)) - math.log(_m(LAT2))) / (math.log(_t(LAT1)) - math.log(_t(LAT2)))
FF = A * _m(LAT1) / (NN * _t(LAT1) ** NN)
RHO0 = FF * _t(LAT0) ** NN


def to_wgs84(x_ft, y_ft):
    x, y = x_ft * FT - X0, y_ft * FT - Y0
    rho = math.copysign(math.sqrt(x * x + (RHO0 - y) ** 2), NN)
    theta = math.atan2(x, RHO0 - y)
    t = (rho / FF) ** (1 / NN)
    lon = LON0 + theta / NN
    phi = math.pi / 2 - 2 * math.atan(t)
    for _ in range(8):
        phi = math.pi / 2 - 2 * math.atan(t * ((1 - E * math.sin(phi)) / (1 + E * math.sin(phi))) ** (E / 2))
    return math.degrees(lon), math.degrees(phi)


# ---------- 读 dbf / shp ----------
def read_dbf(path):
    data = open(path, "rb").read()
    nrec, hlen, rlen = struct.unpack("<IHH", data[4:12])
    fields, off = [], 32
    while data[off] != 0x0D:
        name = data[off:off + 11].split(b"\x00")[0].decode("latin-1")
        fields.append((name, chr(data[off + 11]), data[off + 16])); off += 32
    out = []
    for i in range(nrec):
        rec = data[hlen + i * rlen: hlen + (i + 1) * rlen]
        p, row = 1, {}
        for name, ft, fl in fields:
            row[name] = rec[p:p + fl].decode("latin-1").strip(); p += fl
        out.append(row)
    return out


def read_shp(path):
    data = open(path, "rb").read()
    pos, shapes = 100, []
    while pos < len(data):
        _, clen = struct.unpack(">II", data[pos:pos + 8])
        body = data[pos + 8: pos + 8 + clen * 2]; pos += 8 + clen * 2
        if struct.unpack("<i", body[:4])[0] == 0:
            shapes.append([]); continue
        nparts, npoints = struct.unpack("<ii", body[36:44])
        parts = struct.unpack("<%di" % nparts, body[44:44 + 4 * nparts])
        p0 = 44 + 4 * nparts
        pts = [struct.unpack("<dd", body[p0 + 16 * i: p0 + 16 * i + 16]) for i in range(npoints)]
        shapes.append([pts[parts[i]: (parts[i + 1] if i + 1 < nparts else npoints)] for i in range(nparts)])
    return shapes


rows = read_dbf(os.path.join(BASE, "taxi_zones", "taxi_zones.dbf"))
shapes = read_shp(os.path.join(BASE, "taxi_zones", "taxi_zones.shp"))
feats, cents = [], []
for r, rings in zip(rows, shapes):
    if not rings:
        continue
    zid = int(float(r["LocationID"]))
    ll = [[to_wgs84(x, y) for x, y in ring] for ring in rings]
    xs = [p[0] for ring in ll for p in ring]; ys = [p[1] for ring in ll for p in ring]
    cents.append({"LocationID": zid, "lon": round(sum(xs) / len(xs), 5), "lat": round(sum(ys) / len(ys), 5)})
    simp = []
    for ring in ll:
        pts = [[round(x, 4), round(y, 4)] for x, y in ring]
        ded = [p for i, p in enumerate(pts) if i == 0 or p != pts[i - 1]]
        if len(ded) >= 4:
            simp.append(ded)
    feats.append({"type": "Feature", "properties": {"id": zid, "name": r["zone"], "borough": r["borough"]},
                  "geometry": {"type": "Polygon", "coordinates": simp}})

with open(os.path.join(BASE, "zone_centroids.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["LocationID", "lon", "lat"]); w.writeheader(); w.writerows(cents)
gj = os.path.join(BASE, "zones.geojson")
json.dump({"type": "FeatureCollection", "features": feats}, open(gj, "w"), ensure_ascii=False)
print("centroids", len(cents), "geojson MB %.2f" % (os.path.getsize(gj) / 1e6), cents[0], cents[140])
