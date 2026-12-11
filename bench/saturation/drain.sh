#!/usr/bin/env bash
# v3 포화 처리량 4a: "쌓아 두고 비우기" 실행 1회.
#   a. v3 앱 1개(기본 설정) 기동 → DELETE /admin/reset → 종료. 컨슈머 그룹 v3-event의 telemetry LAG 합이 0이 아니면 멈춘다
#   b. 앱을 모두 끈 채 simulator --mode=replay --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=Infinity 로 쌓는다.
#      telemetry 끝 오프셋 합 증가가 묶음 수와 다르거나 failed > 0이면 멈춘다
#   c. 샘플러(sample.py) 시작 → 구성대로 앱 기동(기동 시각 기록) → health UP → simulator --mode=verify --await-timeout=900 --await-poll=5000 --label={구성}
#      await timeout이거나 결과 행이 없으면 저장 뒤 멈춘다
#   d. 샘플: docker stats(fms-postgres, fms-kafka) 약 1초, java 프로세스 ps 1초, LAG 5초
#   e. bench/dlq/post.sh(events·stats·group) → 앱 종료 → 샘플러 종료 → chunk_log(processed_by 포함)·로그 태그 줄·DLQ 끝 오프셋 저장
# 사용 (저장소 루트, JAVA_HOME 21, docker compose up, :v3-event:bootJar :simulator:bootJar, 8081~8084 비어 있어야 한다):
#   bench/saturation/drain.sh {v5000|v1000} {partition|hybrid} {c3|c6|2x3} {r1|r2|r3}
#   REPLAY_CONCURRENCY=1 bench/saturation/drain.sh …   # 쌓기 송신 스레드 수 (기본 8). 8이 아니면 구성 폴더 이름 끝에 -rc{n}
#   OUT=bench/saturation/raw-check bench/saturation/drain.sh …   # 결과 위치 (기본 bench/saturation/raw)
#   STATS=X|Y bench/saturation/drain.sh …   # 통계 상태 (기본 none: 아무것도 안 함)
#     X: reset 직후 v3 테이블 4개 ANALYZE (빈 테이블 분석 상태) → 쌓기 → 기동
#     Y: reset 전에 4개 테이블 autovacuum_enabled=false → reset → 쌓기 → 앱 기동 → 처리 중 chunk_log n_live_tup ≥ Y_RESTORE_AT(기본 10000)이 되면 true
#        (verify와 병렬로 1초 간격 확인. verify가 먼저 끝나면 그때 true. 다시 켠 시각·그때 n_live_tup → meta.txt stats_restored·stats_restored_n_live)
#        기동 직전 4개 테이블 reltuples가 모두 -1이 아니면 멈춘다
#   앱 기동 직전 4개 테이블 pg_class relpages·reltuples, pg_stat_user_tables last_analyze·last_autoanalyze 등 → pre_start_stats.txt
# 결과: bench/saturation/raw/{데이터}/{모드}-{배치}/{회차}/  (큰 파일 chunk_log.csv.gz·events.json·앱 로그는 logs/ 아래, git 제외)
set -euo pipefail
DATA=${1:?v5000|v1000}; MODE=${2:?partition|hybrid}; PLACE=${3:?c3|c6|2x3}; RUN=${4:?r1}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar
SIM=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
IN=data/golden/seed42-$DATA
LABEL=$MODE-$PLACE
RC=${REPLAY_CONCURRENCY:-8}
SUFFIX=$([ "$RC" = 8 ] || echo "-rc$RC")
STATS=${STATS:-none}
case $STATS in none|X|Y) ;; *) echo "unknown STATS=$STATS" >&2; exit 1 ;; esac
TABLES4="v3.chunk_log v3.vehicle_state v3.trip_event v3.vehicle_hold"
psqlc() { docker exec fms-postgres psql -U root -d fms -v ON_ERROR_STOP=1 -At -c "$1"; }
DIR=$ROOT/${OUT:-bench/saturation/raw}/$DATA/$LABEL$SUFFIX/$RUN; LOGS=$DIR/logs
rm -rf "$DIR"; mkdir -p "$LOGS"; echo '*' > "$LOGS/.gitignore"
now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
offsum() { docker exec fms-kafka kafka-get-offsets --bootstrap-server localhost:9092 --topic telemetry 2>/dev/null | awk -F: '{s+=$3} END{print s}'; }
lagsum() { docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group v3-event 2>/dev/null | awk '$2=="telemetry"{s+=$6} END{print s+0}'; }
up() { for _ in $(seq 1 180); do curl -sf "localhost:$1/actuator/health" | grep -q '"UP"' && return 0; sleep 0.2; done; return 1; }
PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; touch "$DIR/.stop"
  # Y가 중간에 멈춰도 autovacuum을 꺼 둔 채 두지 않는다
  [ "$STATS" = Y ] && for t in $TABLES4; do psqlc "ALTER TABLE $t RESET (autovacuum_enabled)" > /dev/null 2>&1 || true; done; true; }
trap cleanup EXIT
fail() { echo "STOP $DATA $LABEL $RUN: $*" | tee -a "$DIR/meta.txt" >&2; exit 1; }

for p in 8081 8082 8083 8084; do
  lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1 && fail "port $p in use"
done
[ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] || fail "postgres not healthy"

case $MODE in
  partition) MODE_ARGS=(--v3.ordering.mode=partition) ;;
  hybrid)    MODE_ARGS=(--v3.ordering.mode=hybrid --v3.ordering.allowed-lateness=20s --v3.ordering.gap-timeout=3s) ;;
  *) fail "unknown mode $MODE" ;;
esac
case $PLACE in
  c3)  INST=("a 8083 v3-a 3") ;;
  c6)  INST=("a 8083 v3-a 6") ;;
  2x3) INST=("a 8083 v3-a 3" "b 8084 v3-b 3") ;;
  *) fail "unknown placement $PLACE" ;;
esac
CHUNKS=$(wc -l < "$ROOT/simulator/$IN/telemetry.jsonl" | tr -d ' ')
{ echo "data=$DATA chunks=$CHUNKS mode=$MODE place=$PLACE run=$RUN label=$LABEL replay_concurrency=$RC stats=$STATS"; echo "mode_args=${MODE_ARGS[*]}"; } > "$DIR/meta.txt"

# a. (Y: 통계 고정) → reset → (X: 빈 테이블 분석) → LAG 0 확인
#    Y는 autovacuum을 reset "전"에 끈다. reset 뒤에 끄면 그 사이 autovacuum이 빈 테이블을 분석해 reltuples가 0이 될 수 있다
#    (bench/rebalance/raw-coop2/excluded/OUT-r1). TRUNCATE는 reloptions를 지우지 않는다
if [ "$STATS" = Y ]; then
  for t in $TABLES4; do psqlc "ALTER TABLE $t SET (autovacuum_enabled = false)" > /dev/null || fail "alter $t"; done
  echo "stats_set=$(now)" >> "$DIR/meta.txt"
fi
java -jar "$JAR" > "$LOGS/reset-app.log" 2>&1 & PIDS=($!)
up 8083 || fail "reset app did not start"
curl -sf -X DELETE localhost:8083/admin/reset > /dev/null || fail "reset failed"
echo "reset_done=$(now)" >> "$DIR/meta.txt"
if [ "$STATS" = X ]; then
  for t in $TABLES4; do psqlc "ANALYZE $t" > /dev/null || fail "analyze $t"; done
  echo "stats_set=$(now)" >> "$DIR/meta.txt"
fi
kill "${PIDS[0]}"; wait "${PIDS[0]}" 2>/dev/null || true; PIDS=()
L=$(lagsum); echo "lag_before=$L" >> "$DIR/meta.txt"
[ "$L" = 0 ] || fail "LAG before replay = $L"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_before.txt"

# b. 쌓기
O0=$(offsum); T0=$(now)
(cd "$ROOT/simulator" && java -jar "$SIM" --mode=replay --in=$IN --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=$RC --speed=Infinity) > "$DIR/replay.log" 2>&1
T1=$(now); O1=$(offsum)
REPLAY=$(grep -F '[replay]' "$DIR/replay.log" | sed 's/.*\[replay\]/[replay]/' || true)
{ echo "replay_start=$T0"; echo "replay_end=$T1"; echo "offsets_before=$O0"; echo "offsets_after=$O1"; echo "offsets_added=$((O1 - O0))"; echo "replay_line=$REPLAY"; } >> "$DIR/meta.txt"
[ -n "$REPLAY" ] || fail "no [replay] line"
echo "$REPLAY" | grep -q 'failed=0,' || fail "replay failed > 0"
[ $((O1 - O0)) = "$CHUNKS" ] || fail "offsets added $((O1 - O0)) != chunks $CHUNKS"

# c·d. 기동 직전 통계 → 샘플러 → 앱 기동 → (Y: autovacuum 되돌림 감시, verify와 병렬) → verify
y_restore() {   # chunk_log n_live_tup ≥ 기준이거나 verify가 끝나면 4개 테이블 autovacuum_enabled=true. 결과는 $DIR/y_restore.txt
  local n=0 why=threshold
  while :; do
    n=$(psqlc "SELECT n_live_tup FROM pg_stat_user_tables WHERE schemaname = 'v3' AND relname = 'chunk_log'" 2>/dev/null || echo 0)
    [ "${n:-0}" -ge "${Y_RESTORE_AT:-10000}" ] && break
    [ -e "$DIR/.verify_done" ] && { why=verify_end; break; }
    sleep 1
  done
  local t; t=$(now)
  for tb in $TABLES4; do psqlc "ALTER TABLE $tb SET (autovacuum_enabled = true)" > /dev/null; done
  { echo "stats_restored=$t"; echo "stats_restored_n_live=$n"; echo "stats_restored_by=$why"; echo "stats_restored_done=$(now)"; } > "$DIR/y_restore.txt"
}
rm -f "$DIR/.verify_done"
{ echo "t=$(now)"; echo "relname|relpages|reltuples|last_analyze|last_autoanalyze|last_autovacuum|n_live_tup|n_mod_since_analyze|reloptions"
  psqlc "SELECT c.relname, c.relpages, c.reltuples, coalesce(s.last_analyze::text,''), coalesce(s.last_autoanalyze::text,''), coalesce(s.last_autovacuum::text,''), s.n_live_tup, s.n_mod_since_analyze, coalesce(array_to_string(c.reloptions, ';'),'') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_stat_user_tables s ON s.relid = c.oid WHERE n.nspname = 'v3' AND c.relname IN ('chunk_log','vehicle_state','trip_event','vehicle_hold') ORDER BY c.relname"
} > "$DIR/pre_start_stats.txt" || fail "pre-start stats"
# Y: 기동 직전 4개 테이블 reltuples가 모두 -1(분석된 적 없음)이 아니면 멈춘다
if [ "$STATS" = Y ]; then
  RT=$(awk -F'|' 'NR>2{print $3}' "$DIR/pre_start_stats.txt" | sort -u | tr '\n' ' ')
  [ "$RT" = "-1 " ] || fail "pre-start reltuples not all -1: $RT"
fi
: > "$DIR/pids.txt"; rm -f "$DIR/.stop"
python3 "$ROOT/bench/saturation/sample.py" "$DIR" "$DIR/pids.txt" "$DIR/.stop" & SAMPLER=$!
sleep 2
for spec in "${INST[@]}"; do
  set -- $spec
  echo "app_start_$1=$(now)" >> "$DIR/meta.txt"
  java -jar "$JAR" "${MODE_ARGS[@]}" --server.port=$2 --v3.instance-id=$3 --spring.kafka.listener.concurrency=$4 > "$LOGS/app-$1.log" 2>&1 &
  PIDS+=($!); echo "$1 $!" >> "$DIR/pids.txt"
done
YW=; [ "$STATS" = Y ] && { y_restore & YW=$!; }
for spec in "${INST[@]}"; do set -- $spec; up "$2" || fail "app $1 did not start"; echo "app_up_$1=$(now)" >> "$DIR/meta.txt"; done
echo "verify_start=$(now)" >> "$DIR/meta.txt"
(cd "$ROOT/simulator" && java -jar "$SIM" --mode=verify --in=$IN --target=v3 --await-timeout=900 --await-poll=5000 --label=$LABEL) > "$DIR/verify.log" 2>&1 || true
echo "verify_end=$(now)" >> "$DIR/meta.txt"
touch "$DIR/.verify_done"
if [ -n "$YW" ]; then wait "$YW" || true; cat "$DIR/y_restore.txt" >> "$DIR/meta.txt" 2>/dev/null || fail "y_restore missing"; fi
rm -f "$DIR/.verify_done"
for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null || fail "app pid $p died"; done

# e. 저장
NAME=$LABEL-r1 RAW=$LOGS PORT=8083 bash "$ROOT/bench/dlq/post.sh"
# verify가 200ms마다 부르는 /admin/stats 한 번의 응답 시간 (처리가 끝난 뒤, 전체 chunk_log에서 5회)
for _ in 1 2 3 4 5; do curl -s -o /dev/null -w '%{time_total}\n' localhost:8083/admin/stats; done > "$DIR/stats_call_seconds.txt"
mv "$LOGS/$LABEL-r1-stats.json" "$DIR/stats.json"; mv "$LOGS/$LABEL-r1-group.txt" "$DIR/group.txt"; mv "$LOGS/$LABEL-r1-events.json" "$LOGS/events.json"
for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
for p in "${PIDS[@]}"; do wait "$p" 2>/dev/null || true; done; PIDS=()
touch "$DIR/.stop"; wait "$SAMPLER" 2>/dev/null || true
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, kafka_partition, kafka_offset, produced_at, processed_at, processed_by, status FROM v3.chunk_log ORDER BY processed_at) TO STDOUT WITH CSV HEADER" | gzip > "$LOGS/chunk_log.csv.gz"
docker exec fms-postgres psql -U root -d fms -At -c "SELECT status, count(*) FROM v3.chunk_log GROUP BY status ORDER BY status" > "$DIR/status.txt"
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, reason, held_at FROM v3.vehicle_hold ORDER BY vehicle_id) TO STDOUT WITH CSV HEADER" > "$DIR/vehicle_hold.csv"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_after.txt"
for f in "$LOGS"/app-*.log; do
  i=$(basename "$f" .log)
  for tag in '[dedup]' '[infra]' '[retry]' '[dlq]' '[conflict]' '[reorder] gap timeout' '[reorder] gap watermark' '[reorder] stall'; do
    n=$(grep -cF "$tag" "$f" || true); echo "$i $tag $n"
  done
  grep -E '^[^ ]+ +(WARN|ERROR) ' "$f" > "$DIR/$i-warn_error.log" || true
  grep -F '[reorder] stall' "$f" > "$DIR/$i-stall.log" || true
  grep -F '[reorder] gap ' "$f" > "$LOGS/$i-gap.log" || true
done > "$DIR/tags.txt"
grep -E 'processed [0-9]+/[0-9]+|await timeout|\| ' "$DIR/verify.log" | sed 's/.*SimulatorRunner *: //' > "$DIR/verify_result.txt" || true
echo "[$(date +%T)] $DATA $LABEL $RUN: $(grep -E "^\| $LABEL " "$DIR/verify_result.txt" || echo 'no result row')"
grep -q 'await timeout' "$DIR/verify.log" && fail "await timeout"
grep -qE "^\| $LABEL " "$DIR/verify_result.txt" || fail "no result row"
[ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] || fail "postgres not healthy after run"
rm -f "$DIR/.stop"
sleep 3
