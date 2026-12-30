#!/usr/bin/env python3
"""좌표가 PostGIS와 비트 단위로 같은지 확인한다 (외부 패키지 없음).

  python3 bench/geo/check_coords.py geojson [data/geo/seoul-parking.geojson]
      GeoJSON 좌표(json → float)와 geo.parking_lot.geom(서울)의 WKB double을 꼭짓점마다 비교
  python3 bench/geo/check_coords.py geojson-all data/geo/korea-parking.geojson
      위와 같고, geo.parking_lot 전체(전국)와 비교
  python3 bench/geo/check_coords.py csv [data/geo/queries.csv]
      queries.csv의 lon·lat 문자열(float)과 geo.query_point.geom의 WKB double을 비교.
      문자열이 Python repr(float(문자열))과 같은지도 센다

PostGIS 값은 docker exec fms-postgres psql로 ST_AsBinary(geom, 'NDR')를 받아 직접 푼다.
"""
import csv
import json
import struct
import subprocess
import sys


def query(sql):
    out = subprocess.run(["docker", "exec", "fms-postgres", "psql", "-U", "root", "-d", "fms", "-Atc", sql],
                         check=True, capture_output=True, text=True).stdout
    return [line.split("|") for line in out.splitlines() if line]


def coords(b):
    """WKB(NDR) Point/MultiPolygon → [고리마다 [(x, y), …]]"""
    o = 1
    assert b[0] == 1

    def u32():
        nonlocal o
        v = struct.unpack_from("<I", b, o)[0]
        o += 4
        return v

    t = u32()
    if t == 1:
        return [[struct.unpack_from("<dd", b, o)]]
    assert t == 6, t
    rings = []
    for _ in range(u32()):
        assert b[o] == 1
        o += 1
        assert u32() == 3
        for _ in range(u32()):
            n = u32()
            rings.append([struct.unpack_from("<dd", b, o + 16 * i) for i in range(n)])
            o += 16 * n
    return rings


def check_geojson(path, where="WHERE in_seoul"):
    pg = {int(i): coords(bytes.fromhex(h)) for i, h in
          query(f"SELECT id, encode(ST_AsBinary(geom, 'NDR'), 'hex') FROM geo.parking_lot {where} ORDER BY id")}
    gj = json.load(open(path))
    total = diff = shape = 0
    diff_ids = set()
    examples = []
    for f in gj["features"]:
        i = f["properties"]["id"]
        rings_g = [r for poly in f["geometry"]["coordinates"] for r in poly]
        rings_p = pg.pop(i)
        if [len(r) for r in rings_g] != [len(r) for r in rings_p]:
            shape += 1
            continue
        for rg, rp in zip(rings_g, rings_p):
            for (gx, gy), (px, py) in zip(rg, rp):
                total += 1
                if gx != px or gy != py:
                    diff += 1
                    diff_ids.add(i)
                    if len(examples) < 5:
                        examples.append(f"id {i}: postgis ({px!r}, {py!r}) geojson ({gx!r}, {gy!r})")
    print(f"features {len(gj['features'])}, postgis only {len(pg)}, ring shape differs {shape}")
    print(f"vertices {total}, differ {diff}, features with a difference {len(diff_ids)}")
    print(f"xy_coordinate_resolution {gj.get('xy_coordinate_resolution')}")
    for e in examples:
        print("  " + e)
    return diff == 0 and shape == 0 and not pg


def check_csv(path):
    pg = {int(i): coords(bytes.fromhex(h))[0][0] for i, h in
          query("SELECT id, encode(ST_AsBinary(geom, 'NDR'), 'hex') FROM geo.query_point ORDER BY id")}
    rows = list(csv.DictReader(open(path, newline="")))
    diff = not_repr = 0
    for r in rows:
        x, y = float(r["lon"]), float(r["lat"])
        if (x, y) != pg.pop(int(r["id"])):
            diff += 1
        not_repr += (repr(x) != r["lon"]) + (repr(y) != r["lat"])
    print(f"rows {len(rows)}, postgis only {len(pg)}, coordinate pairs differ {diff}, "
          f"strings not equal to repr(float) {not_repr}")
    return diff == 0 and not pg


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "geojson":
        ok = check_geojson(sys.argv[2] if len(sys.argv) > 2 else "data/geo/seoul-parking.geojson")
    elif mode == "geojson-all":
        ok = check_geojson(sys.argv[2] if len(sys.argv) > 2 else "data/geo/korea-parking.geojson", where="")
    elif mode == "csv":
        ok = check_csv(sys.argv[2] if len(sys.argv) > 2 else "data/geo/queries.csv")
    else:
        sys.exit(f"unknown mode {mode}")
    print("OK" if ok else "DIFFERENT")
    sys.exit(0 if ok else 1)
