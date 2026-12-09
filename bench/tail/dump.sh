#!/usr/bin/env bash
# v3.chunk_log 전체와 앱 로그의 idle flush 줄을 bench/tail/raw/로 꺼낸다. run.sh 직후(다음 reset 전)에 실행.
# 사용: bench/tail/dump.sh v3b-10s     (앱 로그: bench/tail/raw/logs/{이름}-r1-app.log)
set -euo pipefail
NAME=${1:?e.g. v3b-10s}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); RAW=${RAW_DIR:-$ROOT/bench/tail/raw}   # run.sh와 같은 RAW_DIR
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, kafka_partition, kafka_offset, produced_at, processed_at, status FROM v3.chunk_log ORDER BY kafka_partition, kafka_offset) TO STDOUT WITH CSV HEADER" > "$RAW/$NAME-chunk_log.csv"
grep -F '[reorder] idle flush' "$RAW/logs/$NAME-r1-app.log" > "$RAW/$NAME-idle_flush.log" || true
grep -F '[reorder] gap timeout' "$RAW/logs/$NAME-r1-app.log" > "$RAW/$NAME-gap_timeout.log" || true   # sequence·hybrid 모드
grep -F '[reorder] gap watermark' "$RAW/logs/$NAME-r1-app.log" > "$RAW/$NAME-gap_watermark.log" || true   # hybrid 모드
echo "$NAME: $(($(wc -l < "$RAW/$NAME-chunk_log.csv") - 1)) chunks, $(wc -l < "$RAW/$NAME-idle_flush.log") idle flush lines, $(wc -l < "$RAW/$NAME-gap_timeout.log") gap timeout lines, $(wc -l < "$RAW/$NAME-gap_watermark.log") gap watermark lines"
