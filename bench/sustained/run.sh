#!/usr/bin/env bash
# v3 지속 부하 4b: 앱을 켠 채로 v5000을 배속 재생 1회 (bench/saturation/live.sh 바탕).
#   a. 포트·postgres·LAG 0 확인. 4개 테이블 autovacuum_enabled=false (통계 고정). chunk_log relfilenode 기록. 기동 직전 통계 → pre_start_stats.txt
#   b. 샘플러(bench/saturation/sample.py) → 앱 기동(hybrid 20s / gap-timeout 3s, 1인스턴스, concurrency {3|6}) → health UP
#   c. 통계 감시(병렬): chunk_log relfilenode가 바뀌면(= experiment 시작의 /admin/reset TRUNCATE) 그때 통계 → post_reset_stats.txt,
#      그 뒤 chunk_log n_live_tup ≥ 10,000이 되면(1초 간격 확인) 4개 테이블 autovacuum_enabled=true. 시각·n_live → meta.txt
#      experiment가 먼저 끝나면 그때 true. 스크립트가 어떻게 끝나든 RESET (autovacuum_enabled)
#   d. simulator --mode=experiment --in=data/golden/seed42-v5000 --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8
#      --speed={배속} --await-timeout=900 --await-poll=5000
#      (experiment 모드는 [replay] 줄을 찍지 않는다. 재생 시작·끝은 chunk_log produced_at(Kafka CreateTime = 송신 시각)의 최소·최대로 본다)
#   e. post.sh(events·stats·group) → 앱 종료 → 샘플러 종료 → chunk_log·상태·태그 줄·DLQ 끝 오프셋·결과 행 저장
#   멈춤: 결과 행 없음, 전송 실패 > 0, await timeout, 앱 죽음
# 사용 (저장소 루트, JAVA_HOME 21, docker compose up, bootJar, 8081~8084 비어 있어야 한다):
#   bench/sustained/run.sh {c3|c6} {배속} {r1|r2…}
# 결과: bench/sustained/raw/{c3|c6}/x{배속}/{회차}/  (chunk_log.csv.gz·events.json·앱 로그는 logs/ 아래, git 제외)
set -euo pipefail
PLACE=${1:?c3|c6}; SPEED=${2:?speed}; RUN=${3:?r1}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar
SIM=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
IN=data/golden/seed42-v5000
LABEL=hybrid-$PLACE
case $PLACE in c3) CONC=3 ;; c6) CONC=6 ;; *) echo "unknown placement $PLACE" >&2; exit 1 ;; esac
DIR=$ROOT/bench/sustained/raw/$PLACE/x$SPEED/$RUN; LOGS=$DIR/logs
rm -rf "$DIR"; mkdir -p "$LOGS"; echo '*' > "$LOGS/.gitignore"
TABLES4="v3.chunk_log v3.vehicle_state v3.trip_event v3.vehicle_hold"
THRESH=${Y_RESTORE_AT:-10000}
now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
lagsum() { docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group v3-event 2>/dev/null | awk '$2=="telemetry"{s+=$6} END{print s+0}'; }
up() { for _ in $(seq 1 180); do curl -sf "localhost:$1/actuator/health" | grep -q '"UP"' && return 0; sleep 0.2; done; return 1; }
psqlc() { docker exec fms-postgres psql -U root -d fms -v ON_ERROR_STOP=1 -At -c "$1"; }
STATS_SQL="SELECT c.relname, c.relpages, c.reltuples, coalesce(s.last_analyze::text,''), coalesce(s.last_autoanalyze::text,''), coalesce(s.last_autovacuum::text,''), s.n_live_tup, s.n_mod_since_analyze, coalesce(array_to_string(c.reloptions, ';'),''), c.relfilenode FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_stat_user_tables s ON s.relid = c.oid WHERE n.nspname = 'v3' AND c.relname IN ('chunk_log','vehicle_state','trip_event','vehicle_hold') ORDER BY c.relname"
stats_snapshot() { echo "t=$(now)"; echo "relname|relpages|reltuples|last_analyze|last_autoanalyze|last_autovacuum|n_live_tup|n_mod_since_analyze|reloptions|relfilenode"; psqlc "$STATS_SQL"; }
APP=; SAMPLER=; YW=
cleanup() {
  [ -n "$APP" ] && kill "$APP" 2>/dev/null || true
  [ -n "$YW" ] && kill "$YW" 2>/dev/null || true
  touch "$DIR/.stop"
  for t in $TABLES4; do psqlc "ALTER TABLE $t RESET (autovacuum_enabled)" > /dev/null 2>&1 || true; done
}
trap cleanup EXIT
fail() { echo "STOP $LABEL x$SPEED $RUN: $*" | tee -a "$DIR/meta.txt" >&2; exit 1; }

for p in 8081 8082 8083 8084; do lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1 && fail "port $p in use"; done
[ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] || fail "postgres not healthy"
CHUNKS=$(wc -l < "$ROOT/simulator/$IN/telemetry.jsonl" | tr -d ' ')
MODE_ARGS=(--v3.ordering.mode=hybrid --v3.ordering.allowed-lateness=20s --v3.ordering.gap-timeout=3s)
{ echo "data=v5000 chunks=$CHUNKS mode=hybrid place=$PLACE concurrency=$CONC speed=$SPEED run=$RUN label=$LABEL"; echo "mode_args=${MODE_ARGS[*]}"; } > "$DIR/meta.txt"

# a. LAG 0 → 통계 고정 → 기동 직전 통계
L=$(lagsum); echo "lag_before=$L" >> "$DIR/meta.txt"; [ "$L" = 0 ] || fail "LAG before = $L"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_before.txt"
for t in $TABLES4; do psqlc "ALTER TABLE $t SET (autovacuum_enabled = false)" > /dev/null || fail "alter $t"; done
echo "stats_set=$(now)" >> "$DIR/meta.txt"
FN0=$(psqlc "SELECT relfilenode FROM pg_class WHERE oid = 'v3.chunk_log'::regclass")
echo "chunk_log_relfilenode_before=$FN0" >> "$DIR/meta.txt"
stats_snapshot > "$DIR/pre_start_stats.txt" || fail "pre-start stats"

# c. 통계 감시 (reset 감지 → n_live ≥ 기준 → autovacuum 되돌림)
y_restore() {
  local fn n=0 why=threshold reset_seen=
  while :; do
    if [ -z "$reset_seen" ]; then
      fn=$(psqlc "SELECT relfilenode FROM pg_class WHERE oid = 'v3.chunk_log'::regclass" 2>/dev/null || echo "$FN0")
      if [ "$fn" != "$FN0" ]; then
        reset_seen=$(now); stats_snapshot > "$DIR/post_reset_stats.txt" 2>/dev/null || true
      fi
    else
      n=$(psqlc "SELECT n_live_tup FROM pg_stat_user_tables WHERE schemaname = 'v3' AND relname = 'chunk_log'" 2>/dev/null || echo 0)
      [ "${n:-0}" -ge "$THRESH" ] && break
    fi
    [ -e "$DIR/.experiment_done" ] && { why=experiment_end; break; }
    sleep 1
  done
  local t; t=$(now)
  for tb in $TABLES4; do psqlc "ALTER TABLE $tb SET (autovacuum_enabled = true)" > /dev/null; done
  { echo "reset_seen=$reset_seen"; echo "stats_restored=$t"; echo "stats_restored_n_live=$n"; echo "stats_restored_by=$why"; echo "stats_restored_done=$(now)"; } > "$DIR/y_restore.txt"
}

# b. 샘플러 → 앱 기동
: > "$DIR/pids.txt"; rm -f "$DIR/.stop" "$DIR/.experiment_done"
python3 "$ROOT/bench/saturation/sample.py" "$DIR" "$DIR/pids.txt" "$DIR/.stop" & SAMPLER=$!
sleep 2
echo "app_start_a=$(now)" >> "$DIR/meta.txt"
java -jar "$JAR" "${MODE_ARGS[@]}" --server.port=8083 --v3.instance-id=v3-a --spring.kafka.listener.concurrency=$CONC > "$LOGS/app-a.log" 2>&1 & APP=$!
echo "a $APP" >> "$DIR/pids.txt"
y_restore & YW=$!
up 8083 || fail "app did not start"; echo "app_up_a=$(now)" >> "$DIR/meta.txt"

# d. 재생 (experiment: reset → 재생 → 처리 대기 → 채점)
echo "experiment_start=$(now)" >> "$DIR/meta.txt"
(cd "$ROOT/simulator" && java -jar "$SIM" --mode=experiment --in=$IN --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=$SPEED --await-timeout=900 --await-poll=5000) > "$DIR/experiment.log" 2>&1 || true
echo "experiment_end=$(now)" >> "$DIR/meta.txt"
touch "$DIR/.experiment_done"; wait "$YW" || true; YW=
cat "$DIR/y_restore.txt" >> "$DIR/meta.txt" 2>/dev/null || fail "y_restore missing"
kill -0 "$APP" 2>/dev/null || fail "app died"

# e. 저장
NAME=$LABEL-r1 RAW=$LOGS PORT=8083 bash "$ROOT/bench/dlq/post.sh"
mv "$LOGS/$LABEL-r1-stats.json" "$DIR/stats.json"; mv "$LOGS/$LABEL-r1-group.txt" "$DIR/group.txt"; mv "$LOGS/$LABEL-r1-events.json" "$LOGS/events.json"
kill "$APP"; wait "$APP" 2>/dev/null || true; APP=
touch "$DIR/.stop"; wait "$SAMPLER" 2>/dev/null || true
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, kafka_partition, kafka_offset, produced_at, processed_at, processed_by, status FROM v3.chunk_log ORDER BY processed_at) TO STDOUT WITH CSV HEADER" | gzip > "$LOGS/chunk_log.csv.gz"
psqlc "SELECT status, count(*) FROM v3.chunk_log GROUP BY status ORDER BY status" > "$DIR/status.txt"
psqlc "SELECT extract(epoch from min(produced_at)), extract(epoch from max(produced_at)), extract(epoch from min(processed_at)), extract(epoch from max(processed_at)), count(*) FROM v3.chunk_log" \
  | awk -F'|' '{print "replay_first_produced=" $1; print "replay_last_produced=" $2; print "first_processed=" $3; print "last_processed=" $4; print "chunk_log_rows=" $5}' >> "$DIR/meta.txt"
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, reason, held_at FROM v3.vehicle_hold ORDER BY vehicle_id) TO STDOUT WITH CSV HEADER" > "$DIR/vehicle_hold.csv"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_after.txt"
f=$LOGS/app-a.log
for tag in '[dedup]' '[infra]' '[retry]' '[dlq]' '[conflict]' '[reorder] gap timeout' '[reorder] gap watermark' '[reorder] stall'; do
  echo "app-a $tag $(grep -cF "$tag" "$f" || true)"
done > "$DIR/tags.txt"
grep -E '^[^ ]+ +(WARN|ERROR) ' "$f" > "$DIR/app-a-warn_error.log" || true
grep -F '[reorder] stall' "$f" > "$DIR/app-a-stall.log" || true
grep -F '[reorder] gap ' "$f" > "$LOGS/app-a-gap.log" || true
grep -E 'processed [0-9]+/[0-9]+|await timeout|\| ' "$DIR/experiment.log" | sed 's/.*SimulatorRunner *: //' > "$DIR/verify_result.txt" || true
ROW=$(grep -E '^\| reordered' "$DIR/verify_result.txt" || true)
echo "[$(date +%T)] $LABEL x$SPEED $RUN: ${ROW:-no result row}"
grep -q 'await timeout' "$DIR/experiment.log" && fail "await timeout"
[ -n "$ROW" ] || fail "no result row"
FAILED=$(echo "$ROW" | awk -F'|' '{gsub(/ /,"",$4); print $4}')
[ "$FAILED" = 0 ] || fail "send failed = $FAILED"
LA=$(lagsum); echo "lag_after=$LA" >> "$DIR/meta.txt"
rm -f "$DIR/.stop" "$DIR/.experiment_done"
sleep 3
