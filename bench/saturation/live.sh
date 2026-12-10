#!/usr/bin/env bash
# 4a 비교용: 앱을 켠 채로 실시간 재생 1회 (쌓아 두지 않음).
#   LAG 0 확인 → 샘플러(sample.py) → 앱 기동(hybrid 20s / gap-timeout 3s, 1인스턴스 c3) → health UP → 기동 직전 통계 저장
#   → simulator --mode=experiment(시작 시 /admin/reset) --chaos=reordered --chaos-seed=1 --concurrency=8 --speed={SPEED, 기본 10}
#     --await-timeout=900 --await-poll=5000 → post.sh → 앱 종료 → chunk_log·태그 줄·DLQ 끝 오프셋 저장
# 사용: bench/saturation/live.sh {v1000|v5000} {r1}
# 결과: bench/saturation/raw-live/{데이터}/hybrid-c3-x{SPEED}/{회차}/
set -euo pipefail
DATA=${1:?v1000}; RUN=${2:?r1}; SPEED=${SPEED:-10}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar
SIM=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
IN=data/golden/seed42-$DATA
LABEL=hybrid-c3
DIR=$ROOT/bench/saturation/raw-live/$DATA/$LABEL-x$SPEED/$RUN; LOGS=$DIR/logs
rm -rf "$DIR"; mkdir -p "$LOGS"; echo '*' > "$LOGS/.gitignore"
now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
lagsum() { docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group v3-event 2>/dev/null | awk '$2=="telemetry"{s+=$6} END{print s+0}'; }
up() { for _ in $(seq 1 180); do curl -sf "localhost:$1/actuator/health" | grep -q '"UP"' && return 0; sleep 0.2; done; return 1; }
psqlc() { docker exec fms-postgres psql -U root -d fms -v ON_ERROR_STOP=1 -At -c "$1"; }
APP=; SAMPLER=
cleanup() { [ -n "$APP" ] && kill "$APP" 2>/dev/null || true; touch "$DIR/.stop"; }
trap cleanup EXIT
fail() { echo "STOP $DATA live $RUN: $*" | tee -a "$DIR/meta.txt" >&2; exit 1; }

for p in 8081 8082 8083 8084; do lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1 && fail "port $p in use"; done
CHUNKS=$(wc -l < "$ROOT/simulator/$IN/telemetry.jsonl" | tr -d ' ')
MODE_ARGS=(--v3.ordering.mode=hybrid --v3.ordering.allowed-lateness=20s --v3.ordering.gap-timeout=3s)
{ echo "data=$DATA chunks=$CHUNKS mode=hybrid place=c3 run=$RUN label=$LABEL speed=$SPEED live=1"; echo "mode_args=${MODE_ARGS[*]}"; } > "$DIR/meta.txt"
L=$(lagsum); echo "lag_before=$L" >> "$DIR/meta.txt"; [ "$L" = 0 ] || fail "LAG before = $L"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_before.txt"

: > "$DIR/pids.txt"; rm -f "$DIR/.stop"
python3 "$ROOT/bench/saturation/sample.py" "$DIR" "$DIR/pids.txt" "$DIR/.stop" & SAMPLER=$!
sleep 2
echo "app_start_a=$(now)" >> "$DIR/meta.txt"
java -jar "$JAR" "${MODE_ARGS[@]}" --server.port=8083 --v3.instance-id=v3-a --spring.kafka.listener.concurrency=3 > "$LOGS/app-a.log" 2>&1 & APP=$!
echo "a $APP" >> "$DIR/pids.txt"
up 8083 || fail "app did not start"; echo "app_up_a=$(now)" >> "$DIR/meta.txt"
{ echo "t=$(now)"; echo "relname|relpages|reltuples|last_analyze|last_autoanalyze|last_autovacuum|n_live_tup|n_mod_since_analyze|reloptions"
  psqlc "SELECT c.relname, c.relpages, c.reltuples, coalesce(s.last_analyze::text,''), coalesce(s.last_autoanalyze::text,''), coalesce(s.last_autovacuum::text,''), s.n_live_tup, s.n_mod_since_analyze, coalesce(array_to_string(c.reloptions, ';'),'') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_stat_user_tables s ON s.relid = c.oid WHERE n.nspname = 'v3' AND c.relname IN ('chunk_log','vehicle_state','trip_event','vehicle_hold') ORDER BY c.relname"
} > "$DIR/pre_start_stats.txt"
echo "experiment_start=$(now)" >> "$DIR/meta.txt"
(cd "$ROOT/simulator" && java -jar "$SIM" --mode=experiment --in=$IN --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=$SPEED --await-timeout=900 --await-poll=5000) > "$DIR/experiment.log" 2>&1 || true
echo "experiment_end=$(now)" >> "$DIR/meta.txt"
kill -0 "$APP" 2>/dev/null || fail "app died"
grep -F '[replay]' "$DIR/experiment.log" | sed 's/.*\[replay\]/replay_line=[replay]/' >> "$DIR/meta.txt" || true

NAME=$LABEL-r1 RAW=$LOGS PORT=8083 bash "$ROOT/bench/dlq/post.sh"
mv "$LOGS/$LABEL-r1-stats.json" "$DIR/stats.json"; mv "$LOGS/$LABEL-r1-group.txt" "$DIR/group.txt"; mv "$LOGS/$LABEL-r1-events.json" "$LOGS/events.json"
kill "$APP"; wait "$APP" 2>/dev/null || true; APP=
touch "$DIR/.stop"; wait "$SAMPLER" 2>/dev/null || true
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, kafka_partition, kafka_offset, produced_at, processed_at, processed_by, status FROM v3.chunk_log ORDER BY processed_at) TO STDOUT WITH CSV HEADER" | gzip > "$LOGS/chunk_log.csv.gz"
psqlc "SELECT status, count(*) FROM v3.chunk_log GROUP BY status ORDER BY status" > "$DIR/status.txt"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_after.txt"
f=$LOGS/app-a.log
for tag in '[dedup]' '[infra]' '[retry]' '[dlq]' '[conflict]' '[reorder] gap timeout' '[reorder] gap watermark' '[reorder] stall'; do
  echo "app-a $tag $(grep -cF "$tag" "$f" || true)"
done > "$DIR/tags.txt"
grep -E '^[^ ]+ +(WARN|ERROR) ' "$f" > "$DIR/app-a-warn_error.log" || true
grep -F '[reorder] gap ' "$f" > "$LOGS/app-a-gap.log" || true
grep -E 'processed [0-9]+/[0-9]+|await timeout|\| ' "$DIR/experiment.log" | sed 's/.*SimulatorRunner *: //' > "$DIR/verify_result.txt" || true
echo "[$(date +%T)] $DATA live x$SPEED $RUN: $(grep -E '^\| reordered' "$DIR/verify_result.txt" || echo 'no result row')"
grep -q 'await timeout' "$DIR/experiment.log" && fail "await timeout"
grep -qE '^\| reordered' "$DIR/verify_result.txt" || fail "no result row"
rm -f "$DIR/.stop"
