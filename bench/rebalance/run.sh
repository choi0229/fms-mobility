#!/usr/bin/env bash
# v3 리밸런스 4c: 밀린 데이터를 비우는 도중 인스턴스를 늘리거나 죽인다 (bench/saturation/drain.sh 바탕, STATS=Y 방식).
#   a. 4개 테이블 autovacuum_enabled=false → v3 앱 1개(기본 설정) 기동 → DELETE /admin/reset → 종료. LAG 합 0이 아니면 멈춘다
#   b. 앱을 모두 끈 채 simulator --mode=replay --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=Infinity 로 v5000을 쌓는다
#   c. 기동 직전 통계 → 샘플러 → 시나리오의 처음 인스턴스 기동 → health UP → verify --await-timeout=900 --await-poll=5000
#      병렬 1: 처리 중 chunk_log n_live_tup ≥ 10,000이면 autovacuum_enabled=true (drain.sh STATS=Y와 같음)
#      병렬 2: 1초마다 chunk_log n_live_tup(pg_stat_user_tables)을 읽어 50,000(EVENT_AT)을 넘으면 이벤트. 시각·n_live → meta.txt
#        (행 수를 count(*)로 세지 않는 것은 chunk_log seq_scan을 늘리지 않으려고. 이벤트 시각까지의 실제 행 수는 분석에서 processed_at으로 센다)
#   d. 시나리오
#      S0   2인스턴스 c3 (v3-a 8083, v3-b 8084), 이벤트 없음 (이벤트 시각만 기록)
#      OUT  v3-a c3 하나로 시작 → 이벤트 때 v3-b c3 기동
#      TERM 2인스턴스 c3 → 이벤트 때 v3-b에 SIGTERM (종료까지 기다린 시각 기록)
#      KILL 2인스턴스 c3 → 이벤트 때 v3-b에 SIGKILL
#   e. 저장: post.sh·stats는 v3-a(8083)로. 앱 로그는 인스턴스별로 모두. chunk_log·vehicle_hold·DLQ 끝 오프셋·태그 줄(인스턴스별)·결과 행
#   멈춤: 기동 직전 4개 테이블 reltuples가 모두 -1이 아님, await timeout, 결과 행 없음, 살아 있어야 할 앱이 죽음 (S0·OUT: a·b, TERM·KILL: a), 쌓기 실패, 쌓기 전 LAG ≠ 0
# 사용: bench/rebalance/run.sh {S0|OUT|TERM|KILL} {r1|r2|r3}
# 결과: $OUT_DIR/{시나리오}/{회차}/  (OUT_DIR 기본 bench/rebalance/raw, 저장소 루트 기준. 큰 파일은 logs/ 아래, git 제외)
set -euo pipefail
SCEN=${1:?S0|OUT|TERM|KILL}; RUN=${2:?r1}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar
SIM=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
IN=data/golden/seed42-v5000
LABEL=$SCEN
EVENT_AT=${EVENT_AT:-50000}
THRESH=${Y_RESTORE_AT:-10000}
OUT_DIR=${OUT_DIR:-bench/rebalance/raw}
DIR=$ROOT/$OUT_DIR/$SCEN/$RUN; LOGS=$DIR/logs
rm -rf "$DIR"; mkdir -p "$LOGS"; echo '*' > "$LOGS/.gitignore"
TABLES4="v3.chunk_log v3.vehicle_state v3.trip_event v3.vehicle_hold"
now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
offsum() { docker exec fms-kafka kafka-get-offsets --bootstrap-server localhost:9092 --topic telemetry 2>/dev/null | awk -F: '{s+=$3} END{print s}'; }
lagsum() { docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group v3-event 2>/dev/null | awk '$2=="telemetry"{s+=$6} END{print s+0}'; }
up() { for _ in $(seq 1 180); do curl -sf "localhost:$1/actuator/health" | grep -q '"UP"' && return 0; sleep 0.2; done; return 1; }
psqlc() { docker exec fms-postgres psql -U root -d fms -v ON_ERROR_STOP=1 -At -c "$1"; }
nlive() { psqlc "SELECT n_live_tup FROM pg_stat_user_tables WHERE schemaname = 'v3' AND relname = 'chunk_log'" 2>/dev/null || echo 0; }
MODE_ARGS=(--v3.ordering.mode=hybrid --v3.ordering.allowed-lateness=20s --v3.ordering.gap-timeout=3s)
start_app() {   # start_app {a|b} → pid를 $DIR/pid_{a|b}에
  local name=$1 port id
  case $name in a) port=8083; id=v3-a ;; b) port=8084; id=v3-b ;; esac
  echo "app_start_$name=$(now)" >> "$DIR/meta.txt"
  java -jar "$JAR" "${MODE_ARGS[@]}" --server.port=$port --v3.instance-id=$id --spring.kafka.listener.concurrency=3 > "$LOGS/app-$name.log" 2>&1 &
  local pid=$!
  echo "$pid" > "$DIR/pid_$name"; echo "$name $pid" >> "$DIR/pids.txt"
}
pid_of() { cat "$DIR/pid_$1" 2>/dev/null || true; }
cleanup() {
  for n in a b; do p=$(pid_of $n); [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  for p in ${BG:-}; do kill "$p" 2>/dev/null || true; done
  touch "$DIR/.stop"
  for t in $TABLES4; do psqlc "ALTER TABLE $t RESET (autovacuum_enabled)" > /dev/null 2>&1 || true; done
}
trap cleanup EXIT
fail() { echo "STOP $SCEN $RUN: $*" | tee -a "$DIR/meta.txt" >&2; exit 1; }

for p in 8081 8082 8083 8084; do lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1 && fail "port $p in use"; done
[ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] || fail "postgres not healthy"
case $SCEN in
  S0|TERM|KILL) FIRST="a b" ;;
  OUT) FIRST="a" ;;
  *) fail "unknown scenario $SCEN" ;;
esac
CHUNKS=$(wc -l < "$ROOT/simulator/$IN/telemetry.jsonl" | tr -d ' ')
{ echo "data=v5000 chunks=$CHUNKS scenario=$SCEN run=$RUN label=$LABEL first=${FIRST// /,} event_at=$EVENT_AT stats=Y"; echo "mode_args=${MODE_ARGS[*]}"; } > "$DIR/meta.txt"

# a. 통계 고정 → reset → LAG 0 확인
#    autovacuum을 reset "전"에 끈다. reset 뒤에 끄면 그 사이 autovacuum이 빈 테이블을 분석해 reltuples가 0이 될 수 있다
#    (raw-coop2/excluded/OUT-r1). TRUNCATE는 reloptions를 지우지 않는다
for t in $TABLES4; do psqlc "ALTER TABLE $t SET (autovacuum_enabled = false)" > /dev/null || fail "alter $t"; done
echo "stats_set=$(now)" >> "$DIR/meta.txt"
java -jar "$JAR" > "$LOGS/reset-app.log" 2>&1 & RP=$!
up 8083 || fail "reset app did not start"
curl -sf -X DELETE localhost:8083/admin/reset > /dev/null || fail "reset failed"
echo "reset_done=$(now)" >> "$DIR/meta.txt"
kill "$RP"; wait "$RP" 2>/dev/null || true
L=$(lagsum); echo "lag_before=$L" >> "$DIR/meta.txt"
[ "$L" = 0 ] || fail "LAG before replay = $L"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_before.txt"

# b. 쌓기
O0=$(offsum); T0=$(now)
(cd "$ROOT/simulator" && java -jar "$SIM" --mode=replay --in=$IN --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=Infinity) > "$DIR/replay.log" 2>&1
T1=$(now); O1=$(offsum)
REPLAY=$(grep -F '[replay]' "$DIR/replay.log" | sed 's/.*\[replay\]/[replay]/' || true)
{ echo "replay_start=$T0"; echo "replay_end=$T1"; echo "offsets_before=$O0"; echo "offsets_after=$O1"; echo "offsets_added=$((O1 - O0))"; echo "replay_line=$REPLAY"; } >> "$DIR/meta.txt"
[ -n "$REPLAY" ] || fail "no [replay] line"
echo "$REPLAY" | grep -q 'failed=0,' || fail "replay failed > 0"
[ $((O1 - O0)) = "$CHUNKS" ] || fail "offsets added $((O1 - O0)) != chunks $CHUNKS"

# c. 기동 직전 통계 → 샘플러 → 앱 기동
{ echo "t=$(now)"; echo "relname|relpages|reltuples|last_analyze|last_autoanalyze|last_autovacuum|n_live_tup|n_mod_since_analyze|reloptions"
  psqlc "SELECT c.relname, c.relpages, c.reltuples, coalesce(s.last_analyze::text,''), coalesce(s.last_autoanalyze::text,''), coalesce(s.last_autovacuum::text,''), s.n_live_tup, s.n_mod_since_analyze, coalesce(array_to_string(c.reloptions, ';'),'') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_stat_user_tables s ON s.relid = c.oid WHERE n.nspname = 'v3' AND c.relname IN ('chunk_log','vehicle_state','trip_event','vehicle_hold') ORDER BY c.relname"
} > "$DIR/pre_start_stats.txt" || fail "pre-start stats"
# 기동 직전 4개 테이블 reltuples가 모두 -1(분석된 적 없음)이 아니면 멈춘다
RT=$(awk -F'|' 'NR>2{print $3}' "$DIR/pre_start_stats.txt" | sort -u | tr '\n' ' ')
[ "$RT" = "-1 " ] || fail "pre-start reltuples not all -1: $RT"
: > "$DIR/pids.txt"; rm -f "$DIR/.stop" "$DIR/.verify_done"
python3 "$ROOT/bench/saturation/sample.py" "$DIR" "$DIR/pids.txt" "$DIR/.stop" & SAMPLER=$!
sleep 2

y_restore() {
  local n=0 why=threshold
  while :; do
    n=$(nlive); [ "${n:-0}" -ge "$THRESH" ] && break
    [ -e "$DIR/.verify_done" ] && { why=verify_end; break; }
    sleep 1
  done
  local t; t=$(now)
  for tb in $TABLES4; do psqlc "ALTER TABLE $tb SET (autovacuum_enabled = true)" > /dev/null; done
  { echo "stats_restored=$t"; echo "stats_restored_n_live=$n"; echo "stats_restored_by=$why"; echo "stats_restored_done=$(now)"; } > "$DIR/y_restore.txt"
}
event() {
  local n=0
  while :; do
    n=$(nlive); [ "${n:-0}" -gt "$EVENT_AT" ] && break
    [ -e "$DIR/.verify_done" ] && { echo "event_skipped=verify_end" > "$DIR/event.txt"; return; }
    sleep 1
  done
  local t; t=$(now)
  { echo "event=$t"; echo "event_n_live=$n"; } > "$DIR/event.txt"
  local pb; pb=$(pid_of b)
  case $SCEN in
    S0) ;;
    OUT) start_app b; local u=fail; up 8084 && u=ok; echo "event_app_up_b=$(now) ($u)" >> "$DIR/event.txt" ;;
    TERM) kill -TERM "$pb"; echo "event_signal=TERM pid=$pb" >> "$DIR/event.txt"
          while kill -0 "$pb" 2>/dev/null; do sleep 0.1; done; echo "event_b_exited=$(now)" >> "$DIR/event.txt" ;;
    KILL) kill -9 "$pb"; echo "event_signal=KILL pid=$pb" >> "$DIR/event.txt"
          while kill -0 "$pb" 2>/dev/null; do sleep 0.1; done; echo "event_b_exited=$(now)" >> "$DIR/event.txt" ;;
  esac
}

for n in $FIRST; do start_app "$n"; done
for n in $FIRST; do case $n in a) port=8083 ;; b) port=8084 ;; esac; up $port || fail "app $n did not start"; echo "app_up_$n=$(now)" >> "$DIR/meta.txt"; done
y_restore & YW=$!
event & EW=$!
BG="$YW $EW"
echo "verify_start=$(now)" >> "$DIR/meta.txt"
(cd "$ROOT/simulator" && java -jar "$SIM" --mode=verify --in=$IN --target=v3 --await-timeout=900 --await-poll=5000 --label=$LABEL) > "$DIR/verify.log" 2>&1 || true
echo "verify_end=$(now)" >> "$DIR/meta.txt"
touch "$DIR/.verify_done"
wait "$YW" || true; wait "$EW" || true; BG=
cat "$DIR/y_restore.txt" "$DIR/event.txt" >> "$DIR/meta.txt" 2>/dev/null || true
case $SCEN in S0|OUT) ALIVE="a b" ;; TERM|KILL) ALIVE="a" ;; esac
for n in $ALIVE; do p=$(pid_of $n); [ -n "$p" ] && kill -0 "$p" 2>/dev/null || fail "app $n (pid ${p:-none}) not alive"; done

# e. 저장 (v3-a로)
NAME=$LABEL-r1 RAW=$LOGS PORT=8083 bash "$ROOT/bench/dlq/post.sh"
for _ in 1 2 3 4 5; do curl -s -o /dev/null -w '%{time_total}\n' localhost:8083/admin/stats; done > "$DIR/stats_call_seconds.txt"
mv "$LOGS/$LABEL-r1-stats.json" "$DIR/stats.json"; mv "$LOGS/$LABEL-r1-group.txt" "$DIR/group.txt"; mv "$LOGS/$LABEL-r1-events.json" "$LOGS/events.json"
[ " $ALIVE " = " a b " ] && curl -sf localhost:8084/admin/stats > "$DIR/stats-b.json" || true
for n in a b; do p=$(pid_of $n); [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
for n in a b; do p=$(pid_of $n); [ -n "$p" ] && { while kill -0 "$p" 2>/dev/null; do sleep 0.2; done; } || true; done
touch "$DIR/.stop"; wait "$SAMPLER" 2>/dev/null || true
LA=$(lagsum); echo "lag_after=$LA" >> "$DIR/meta.txt"
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, kafka_partition, kafka_offset, produced_at, processed_at, processed_by, status FROM v3.chunk_log ORDER BY processed_at) TO STDOUT WITH CSV HEADER" | gzip > "$LOGS/chunk_log.csv.gz"
psqlc "SELECT status, count(*) FROM v3.chunk_log GROUP BY status ORDER BY status" > "$DIR/status.txt"
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, reason, held_at FROM v3.vehicle_hold ORDER BY vehicle_id) TO STDOUT WITH CSV HEADER" > "$DIR/vehicle_hold.csv"
"$ROOT/bench/dlq/offsets.sh" > "$DIR/dlq_after.txt"
for f in "$LOGS"/app-*.log; do
  i=$(basename "$f" .log)
  for tag in '[dedup]' '[infra]' '[retry]' '[dlq]' '[conflict]' '[reorder] gap timeout' '[reorder] gap watermark' '[reorder] stall' '[reorder] drop queues' '[rebalance] revoked' '[rebalance] lost' '[commit] rejected' '[commit] deferred'; do
    n=$(grep -cF "$tag" "$f" || true); echo "$i $tag $n"
  done
  grep -E '^[^ ]+ +(WARN|ERROR) ' "$f" > "$DIR/$i-warn_error.log" || true
  grep -E '\[rebalance\]|\[reorder\] (drop|stall)|Adding newly assigned|Revoke previously assigned|Lost previously assigned|Successfully synced group|Request joining group|Member .* sending LeaveGroup|partitions (assigned|revoked)|Shutting down|stopped|Consumer stopped|\[commit\]' "$f" > "$DIR/$i-rebalance.log" || true
  grep -F '[dedup]' "$f" > "$DIR/$i-dedup.log" || true
  grep -A5 'Updating assignment with' "$f" > "$DIR/$i-assignment.log" || true   # cooperative: 할당 갱신(Assigned/Added/Revoked) 블록
  grep -F '[reorder] gap ' "$f" > "$LOGS/$i-gap.log" || true
done > "$DIR/tags.txt"
grep -E 'processed [0-9]+/[0-9]+|await timeout|\| ' "$DIR/verify.log" | sed 's/.*SimulatorRunner *: //' > "$DIR/verify_result.txt" || true
echo "[$(date +%T)] $SCEN $RUN: $(grep -E "^\| $LABEL " "$DIR/verify_result.txt" || echo 'no result row')"
grep -q 'await timeout' "$DIR/verify.log" && fail "await timeout"
grep -qE "^\| $LABEL " "$DIR/verify_result.txt" || fail "no result row"
[ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] || fail "postgres not healthy after run"
rm -f "$DIR/.stop" "$DIR/.verify_done"
sleep 3
