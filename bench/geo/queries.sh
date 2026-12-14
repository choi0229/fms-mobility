#!/usr/bin/env bash
# 질의 점과 PostGIS 정답을 만들고 CSV로 내보낸다. bench/geo/load.sh 뒤에 실행.
#
#   bench/geo/queries.sh
#
# 결과 (data/는 git 제외):
#   data/geo/queries.csv       id,lon,lat,kind
#   data/geo/answers-4326.csv  id,lot_ids   (ST_Covers(geom, 점), 주차장 id 순, ';' 구분, 없으면 빈칸)
#   data/geo/answers-5179.csv  id,lot_ids   (ST_Covers(geom_5179, ST_Transform(점, 5179)))
# 좌표는 PostgreSQL float8 출력(extra_float_digits = 1: 왕복하면 같은 double이 되는 가장 짧은 표기)으로 쓰고,
# check_coords.py csv로 geo.query_point.geom과 비트 단위로 같은지 확인한다.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
mkdir -p data/geo

psql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning -c extra_float_digits=1' fms-postgres psql -U root -d fms -v ON_ERROR_STOP=1 -q "$@"; }
step() { echo "[$(date +%H:%M:%S)] $*"; }

T0=$(date +%s)
step "queries.sql (질의 점 + 정답)"
psql -P pager=off < bench/geo/queries.sql
T1=$(date +%s)

step "CSV 내보내기"
psql -c "\copy (SELECT id, lon, lat, kind FROM geo.query_point ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER)" > data/geo/queries.csv
psql -c "\copy (SELECT id, NULLIF(array_to_string(lots_4326, ';'), '') AS lot_ids FROM geo.query_answer ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER)" > data/geo/answers-4326.csv
psql -c "\copy (SELECT id, NULLIF(array_to_string(lots_5179, ';'), '') AS lot_ids FROM geo.query_answer ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER)" > data/geo/answers-5179.csv
T2=$(date +%s)

step "좌표 왕복 확인"
python3 bench/geo/check_coords.py csv data/geo/queries.csv

shasum -a 256 data/geo/queries.csv data/geo/answers-4326.csv data/geo/answers-5179.csv
wc -l data/geo/queries.csv data/geo/answers-4326.csv data/geo/answers-5179.csv
step "끝 (sql $((T1 - T0))s, csv $((T2 - T1))s)"
