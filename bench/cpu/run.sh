#!/usr/bin/env bash
# 마일스톤 4: CPU·Heap 측정. 구성 하나를 N회 돌린다. 앱은 회차마다 새로 띄운다.
#
# 준비 (저장소 루트에서)
#   export JAVA_HOME=$(/usr/libexec/java_home -v 21); export PATH="$JAVA_HOME/bin:$PATH"
#   docker compose up -d            # postgres, redis, zookeeper, kafka, prometheus(:9090), grafana(:3000)
#   ./gradlew :v2-batch:bootJar :v3-event:bootJar :simulator:bootJar
#   v1/v2/v3 앱은 모두 꺼 둔다 (8081~8083이 비어 있어야 시작한다)
#
# 실행
#   bench/cpu/run.sh v2  3      # v2-batch, 락 끔, 배치 1초·허용 지연 3초(기본값)
#   bench/cpu/run.sh v3a 3      # v3-event --v3.ordering.mode=partition
#   bench/cpu/run.sh v3b 3      # v3-event --v3.ordering.mode=watermark --v3.ordering.allowed-lateness=10s
#   python3 bench/cpu/summarize.py   # raw/*.csv → 구성 × 구간 표
#
# 회차 절차
#   앱 기동 → health UP → 30초 대기(JIT 워밍업) → reset
#   → idle_before 60초 → process(시뮬레이터 시작~종료) → idle_after 60초 → 앱 종료
#
# 산출 (bench/cpu/raw/)
#   {cfg}-r{n}-phases.csv  구간별 시작·끝(epoch 초)
#   {cfg}-r{n}-app.csv     Prometheus에서 꺼낸 process_cpu_usage, heap 합계 (1초)
#   {cfg}-r{n}-docker.csv  docker stats: fms-postgres, fms-kafka CPU%·메모리 (1초)
#   {cfg}-r{n}-sim.log     시뮬레이터 출력 (마지막 결과 행 확인용)
#   logs/{cfg}-r{n}-app.log  앱 로그 (git 제외)
set -euo pipefail

CFG=${1:?v2|v3a|v3b}; RUNS=${2:-3}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RAW=$ROOT/bench/cpu/raw; mkdir -p "$RAW/logs"
WARMUP=${WARMUP:-30}; IDLE=${IDLE:-60}

case $CFG in
  v2)  JAR=$ROOT/v2-batch/build/libs/v2-batch-0.0.1-SNAPSHOT.jar; PORT=8082; JOB=v2-batch; TARGET=v2
       APP_ARGS=(--v2.lock.enabled=false) ;;
  v3a) JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar; PORT=8083; JOB=v3-event; TARGET=v3
       APP_ARGS=(--v3.ordering.mode=partition) ;;
  v3b) JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar; PORT=8083; JOB=v3-event; TARGET=v3
       APP_ARGS=(--v3.ordering.mode=watermark --v3.ordering.allowed-lateness=10s) ;;
  *) echo "unknown config: $CFG" >&2; exit 1 ;;
esac
SIM_JAR=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
SIM_ARGS=(--mode=experiment --in=data/golden/seed42-v100 --target=$TARGET --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=10)

for p in 8081 8082 8083; do
  if lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1; then echo "port $p in use: stop other apps first" >&2; exit 1; fi
done
curl -sf localhost:9090/-/ready >/dev/null || { echo "prometheus not ready (:9090)" >&2; exit 1; }

now() { date +%s; }
log() { echo "[$(date +%T)] $CFG r$RUN: $*"; }

for RUN in $(seq 1 "$RUNS"); do
  NAME=$CFG-r$RUN
  python3 "$ROOT/bench/cpu/docker_stats.py" "$RAW/$NAME-docker.csv" fms-postgres fms-kafka &
  STATS_PID=$!

  java -jar "$JAR" "${APP_ARGS[@]}" > "$RAW/logs/$NAME-app.log" 2>&1 &
  APP_PID=$!
  trap 'kill $APP_PID $STATS_PID 2>/dev/null || true' EXIT
  for _ in $(seq 1 120); do
    curl -sf "localhost:$PORT/actuator/health" | grep -q '"UP"' && break; sleep 1
  done
  curl -sf "localhost:$PORT/actuator/health" | grep -q '"UP"' || { log "app did not start"; exit 1; }
  log "app up (pid $APP_PID), warmup ${WARMUP}s"
  sleep "$WARMUP"
  curl -sf -X DELETE "localhost:$PORT/admin/reset" >/dev/null

  echo "phase,start_epoch,end_epoch" > "$RAW/$NAME-phases.csv"
  S=$(now); log "idle_before ${IDLE}s"; sleep "$IDLE"; E=$(now)
  echo "idle_before,$S,$E" >> "$RAW/$NAME-phases.csv"

  S=$(now); log "process (simulator)"
  (cd "$ROOT/simulator" && java -jar "$SIM_JAR" "${SIM_ARGS[@]}") > "$RAW/$NAME-sim.log" 2>&1
  E=$(now); echo "process,$S,$E" >> "$RAW/$NAME-phases.csv"
  log "process done in $((E - S))s: $(grep -E '\| reordered \+ c8' "$RAW/$NAME-sim.log" | sed 's/.*\] [^|]*//' | tail -1)"

  S=$(now); log "idle_after ${IDLE}s"; sleep "$IDLE"; E=$(now)
  echo "idle_after,$S,$E" >> "$RAW/$NAME-phases.csv"

  sleep 3   # 마지막 구간의 스크레이프가 들어오도록
  python3 "$ROOT/bench/cpu/export_prom.py" "$JOB" "$(sed -n 2p "$RAW/$NAME-phases.csv" | cut -d, -f2)" "$E" "$RAW/$NAME-app.csv"

  kill "$APP_PID"; wait "$APP_PID" 2>/dev/null || true
  kill -TERM "$STATS_PID"; wait "$STATS_PID" 2>/dev/null || true
  trap - EXIT
  log "done"
  sleep 10   # 다음 회차 전 정리
done
