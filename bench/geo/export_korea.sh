#!/usr/bin/env bash
# geo.parking_lot 전체(전국)를 GeoJSON으로 내보낸다. load.sh의 서울 내보내기와 같은 열·정밀도이고 WHERE in_seoul만 없다.
#
#   bench/geo/export_korea.sh        (먼저 bench/geo/load.sh로 geo.parking_lot을 만들어 둔다)
#
# - 도구: load.sh와 같은 GDAL docker 이미지 $GDAL_IMAGE
# - 결과: data/geo/korea-parking.geojson (git 제외)
# - 확인: python3 bench/geo/check_coords.py geojson-all data/geo/korea-parking.geojson
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
GDAL_IMAGE=${GDAL_IMAGE:-ghcr.io/osgeo/gdal:ubuntu-small-3.10.3}
NETWORK=${NETWORK:-fms-mobility_fms-network}
PG="PG:host=postgres port=5432 dbname=fms user=root password=rootpassword"
OUT=data/geo/korea-parking.geojson

cd "$ROOT"
mkdir -p data/geo

echo "[$(date +%H:%M:%S)] GeoJSON 내보내기 → $OUT"
rm -f "$OUT"
docker run --rm --network "$NETWORK" -v "$ROOT:/w" -w /w "$GDAL_IMAGE" \
  ogr2ogr -f GeoJSON "$OUT" "$PG" \
  -sql "SELECT id, osm_id, name, parking, gu, geom FROM geo.parking_lot ORDER BY id" \
  -nln korea_parking -lco COORDINATE_PRECISION=15 -lco WRITE_NAME=NO
echo "[$(date +%H:%M:%S)] 끝: $(wc -c < "$OUT") 바이트"
