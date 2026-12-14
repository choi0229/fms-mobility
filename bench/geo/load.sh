#!/usr/bin/env bash
# OSM 주차장 폴리곤·서울 행정경계를 PostGIS 스키마 geo에 적재하고, 서울 주차장을 GeoJSON으로 내보낸다.
#
#   bench/geo/load.sh [pbf]      (기본: data/osm/south-korea-261212.osm.pbf)
#
# - 도구: GDAL(ogr2ogr·ogrinfo) docker 이미지 $GDAL_IMAGE. 로컬 설치 없이 버전을 고정한다.
#   OSM 드라이버 설정은 bench/geo/osmconf.ini (기본값에서 attributes만 바꿈)
# - DB: docker compose의 fms-postgres(postgis/postgis:16-3.4). psql은 그 컨테이너 안의 것을 쓴다.
# - 다시 돌리면 스키마 geo를 지우고 처음부터 만든다(같은 pbf면 같은 결과). GiST 인덱스는 만들지 않는다.
# - 결과: geo.osm_area_raw(원본 면, 주차장 + 행정경계), geo.boundary, geo.parking_lot, geo.parking_lot_validity,
#         geo.load_meta(점 주차장 수 등), data/geo/seoul-parking.geojson
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PBF=${1:-data/osm/south-korea-261212.osm.pbf}
GDAL_IMAGE=${GDAL_IMAGE:-ghcr.io/osgeo/gdal:ubuntu-small-3.10.3}
NETWORK=${NETWORK:-fms-mobility_fms-network}
PG="PG:host=postgres port=5432 dbname=fms user=root password=rootpassword"
OUT=data/geo/seoul-parking.geojson

cd "$ROOT"
[ -f "$PBF" ] || { echo "no pbf: $PBF" >&2; exit 1; }
mkdir -p data/geo

psql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' fms-postgres psql -U root -d fms -v ON_ERROR_STOP=1 -q "$@"; }
gdal() {
  docker run --rm --network "$NETWORK" -v "$ROOT:/w" -w /w \
    -e OSM_CONFIG_FILE=/w/bench/geo/osmconf.ini -e OSM_MAX_TMPFILE_SIZE=2000 -e PG_USE_COPY=YES \
    "$GDAL_IMAGE" "$@"
}
step() { echo "[$(date +%H:%M:%S)] $*"; }
T0=$(date +%s)

step "schema geo 초기화"
psql <<'SQL'
DROP SCHEMA IF EXISTS geo CASCADE;
CREATE SCHEMA geo;
CREATE TABLE geo.load_meta (key text PRIMARY KEY, value text);
SQL

step "ogr2ogr: multipolygons (amenity=parking 또는 boundary=administrative) → geo.osm_area_raw"
gdal ogr2ogr -f PostgreSQL "$PG" "$PBF" multipolygons \
  -where "amenity = 'parking' OR boundary = 'administrative'" \
  -nln geo.osm_area_raw -nlt MULTIPOLYGON -lco GEOMETRY_NAME=geom -lco FID=ogc_fid \
  -lco SPATIAL_INDEX=NONE -gt 65536 2> data/geo/ogr2ogr-multipolygons.err || { cat data/geo/ogr2ogr-multipolygons.err >&2; exit 1; }
T1=$(date +%s)

step "ogrinfo: points 중 amenity=parking 개수 (적재하지 않음)"
POINTS=$(gdal ogrinfo -ro -q "$PBF" -sql "SELECT COUNT(*) AS n FROM points WHERE amenity = 'parking'" 2>/dev/null \
  | sed -n 's/^ *n (Integer[^)]*) = \([0-9]*\).*/\1/p')
[ -n "$POINTS" ] || { echo "point count failed" >&2; exit 1; }
T2=$(date +%s)

step "SQL: boundary, parking_lot"
psql -v points="$POINTS" -v pbf="$PBF" <<'SQL'
INSERT INTO geo.load_meta VALUES
  ('pbf', :'pbf'),
  ('parking_points', :'points'),
  ('ogr2ogr_warnings', NULL);

-- 행정경계: 서울특별시(admin_level 4)와 그 안의 자치구(admin_level 6)
CREATE TABLE geo.boundary (
  id int PRIMARY KEY,
  osm_id bigint NOT NULL,
  name text NOT NULL,
  admin_level int NOT NULL,
  geom geometry(MultiPolygon, 4326) NOT NULL
);
WITH seoul AS (
  SELECT osm_id::bigint AS osm_id, name, 4 AS admin_level,
         ST_Multi(ST_CollectionExtract(ST_MakeValid(geom), 3)) AS geom
  FROM geo.osm_area_raw
  WHERE boundary = 'administrative' AND admin_level = '4' AND name = '서울특별시' AND osm_id IS NOT NULL
), gu AS (
  SELECT r.osm_id::bigint AS osm_id, r.name, 6 AS admin_level,
         ST_Multi(ST_CollectionExtract(ST_MakeValid(r.geom), 3)) AS geom
  FROM geo.osm_area_raw r, seoul s
  WHERE r.boundary = 'administrative' AND r.admin_level = '6' AND r.osm_id IS NOT NULL
    AND ST_Within(ST_PointOnSurface(r.geom), s.geom)
)
INSERT INTO geo.boundary
SELECT row_number() OVER (ORDER BY admin_level, osm_id), osm_id, name, admin_level, geom
FROM (SELECT * FROM seoul UNION ALL SELECT * FROM gu) b;

-- 주차장: 원본 유효성·MakeValid 결과 기록
CREATE TABLE geo.parking_lot_validity AS
SELECT CASE WHEN osm_id IS NOT NULL THEN 'relation' ELSE 'way' END AS osm_type,
       COALESCE(osm_id, osm_way_id)::bigint AS osm_id,
       GeometryType(geom) AS raw_type,
       ST_NumGeometries(geom) AS raw_parts,
       ST_IsValid(geom) AS raw_valid,
       CASE WHEN ST_IsValid(geom) THEN NULL ELSE ST_IsValidReason(geom) END AS raw_reason,
       GeometryType(ST_MakeValid(geom)) AS made_valid_type,
       ST_NumGeometries(ST_CollectionExtract(ST_MakeValid(geom), 3)) AS valid_parts,
       ST_IsEmpty(ST_CollectionExtract(ST_MakeValid(geom), 3)) AS valid_empty
FROM geo.osm_area_raw
WHERE amenity = 'parking';

CREATE TABLE geo.parking_lot (
  id int PRIMARY KEY,
  osm_type text NOT NULL,
  osm_id bigint NOT NULL,
  name text,
  parking text,
  access text,
  geom geometry(MultiPolygon, 4326) NOT NULL,
  geom_5179 geometry(MultiPolygon, 5179) NOT NULL,
  area_m2 double precision NOT NULL,
  vertex_count int NOT NULL,
  gu text,
  in_seoul boolean NOT NULL
);
WITH src AS (
  SELECT CASE WHEN osm_id IS NOT NULL THEN 'relation' ELSE 'way' END AS osm_type,
         COALESCE(osm_id, osm_way_id)::bigint AS osm_id,
         name, parking, access,
         ST_Multi(ST_CollectionExtract(ST_MakeValid(geom), 3)) AS geom
  FROM geo.osm_area_raw
  WHERE amenity = 'parking'
), lot AS (
  SELECT *, ST_PointOnSurface(geom) AS pos FROM src WHERE NOT ST_IsEmpty(geom)
)
INSERT INTO geo.parking_lot
SELECT row_number() OVER (ORDER BY l.osm_type DESC, l.osm_id),
       l.osm_type, l.osm_id, l.name, l.parking, l.access,
       l.geom, ST_Transform(l.geom, 5179), ST_Area(ST_Transform(l.geom, 5179)), ST_NPoints(l.geom),
       (SELECT b.name FROM geo.boundary b WHERE b.admin_level = 6 AND ST_Within(l.pos, b.geom) ORDER BY b.osm_id LIMIT 1),
       EXISTS (SELECT 1 FROM geo.boundary b WHERE b.admin_level = 4 AND ST_Within(l.pos, b.geom))
FROM lot l;

ANALYZE geo.osm_area_raw;
ANALYZE geo.boundary;
ANALYZE geo.parking_lot_validity;
ANALYZE geo.parking_lot;
SQL
T3=$(date +%s)

WARN=$(grep -c . data/geo/ogr2ogr-multipolygons.err || true)
psql -c "UPDATE geo.load_meta SET value = '$WARN' WHERE key = 'ogr2ogr_warnings'"

step "GeoJSON 내보내기 → $OUT"
rm -f "$OUT"
gdal ogr2ogr -f GeoJSON "$OUT" "$PG" \
  -sql "SELECT id, osm_id, name, parking, gu, geom FROM geo.parking_lot WHERE in_seoul ORDER BY id" \
  -nln seoul_parking -lco COORDINATE_PRECISION=15 -lco WRITE_NAME=NO
T4=$(date +%s)

psql -At <<SQL
INSERT INTO geo.load_meta VALUES
  ('sec_multipolygons', '$((T1 - T0))'), ('sec_points', '$((T2 - T1))'),
  ('sec_sql', '$((T3 - T2))'), ('sec_geojson', '$((T4 - T3))'), ('sec_total', '$((T4 - T0))');
SELECT key || ' = ' || COALESCE(value, '') FROM geo.load_meta ORDER BY key;
SELECT 'parking_lot = ' || count(*) || ', in_seoul = ' || count(*) FILTER (WHERE in_seoul) FROM geo.parking_lot;
SELECT 'boundary = ' || count(*) FILTER (WHERE admin_level = 4) || ' + gu ' || count(*) FILTER (WHERE admin_level = 6) FROM geo.boundary;
SQL
step "끝 ($((T4 - T0))s)"
