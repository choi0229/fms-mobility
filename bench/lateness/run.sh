#!/usr/bin/env bash
# 허용 지연별 정확도·지연. 구성 하나 × 허용 지연 하나를 N회 돌린다. 앱은 회차마다 새로 띄운다.
#
# 준비 (저장소 루트에서): bench/cpu/run.sh 머리 주석과 같다
#   export JAVA_HOME=$(/usr/libexec/java_home -v 21); export PATH="$JAVA_HOME/bin:$PATH"
#   docker compose up -d
#   ./gradlew :v2-batch:bootJar :v3-event:bootJar :simulator:bootJar
#   v1/v2/v3 앱은 모두 꺼 둔다
#
# 실행
#   for l in 0s 1s 3s 5s 10s; do bench/lateness/run.sh v2 $l 3; done
#   for l in 3s 10s;          do bench/lateness/run.sh v3b $l 3; done
#   python3 bench/lateness/summarize.py
#   bench/lateness/run.sh v3s 1s 1          # v3 시퀀스 재정렬, 두 번째 인자 = gap-timeout (bench/seq/sweep.sh)
#   bench/lateness/run.sh v3h 20s 1         # v3 혼합 재정렬, 두 번째 인자 = allowed-lateness, gap-timeout 3s (bench/hybrid/sweep.sh)
#   RAW_DIR=$PWD/bench/tail/raw bench/lateness/run.sh v3b 10s 1   # 출력 위치만 바꿔 실행
#   EXTRA_ARGS="--spring.kafka.listener.poll-timeout=5s" bench/lateness/run.sh v3b 15s 1   # 앱 인자 추가
#   SIM_EXTRA_ARGS="--drop-ratio=0.01" bench/lateness/run.sh v2 10s 1   # 시뮬레이터 인자 추가
#   bench/lateness/run.sh v3a na 1          # v3-A(mode=partition), 두 번째 인자는 이름에만 쓴다 (bench/dlq/sweep.sh)
#   SIM_BG_CMD="sleep 30; docker pause fms-postgres; sleep 5; docker unpause fms-postgres" …   # 시뮬레이터와 함께 백그라운드로 실행
#   POST_SIM_CMD="curl -s localhost:8083/admin/events > …" …   # 시뮬레이터가 끝난 뒤, 앱을 끄기 전에 실행 (NAME·RAW·PORT를 넘긴다)
#
# 회차: 앱 기동(java -jar) → health UP → 10초 대기 → 시뮬레이터(시작 시 reset 호출) → 앱 종료
# 산출: raw/{cfg}-{lateness}-r{n}-sim.log (결과 행, [v2] chunk status / [v3] stats 로그)
#       raw/logs/...-app.log (git 제외)
set -euo pipefail

# 두 번째 인자: v2·v3b·v3h는 허용 지연, v3s는 gap-timeout, v3a는 이름에만 쓴다
CFG=${1:?v2|v3a|v3b|v3s|v3h}; LATENESS=${2:?e.g. 3s}; RUNS=${3:-3}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RAW=${RAW_DIR:-$ROOT/bench/lateness/raw}; mkdir -p "$RAW/logs"   # RAW_DIR: 다른 실험이 결과를 따로 둘 때 (예: bench/tail/raw)
WAIT=${WAIT:-10}

case $CFG in
  v2)  JAR=$ROOT/v2-batch/build/libs/v2-batch-0.0.1-SNAPSHOT.jar; PORT=8082; TARGET=v2
       APP_ARGS=(--v2.lock.enabled=false --v2.batch.allowed-lateness=$LATENESS) ;;
  v3a) JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar; PORT=8083; TARGET=v3   # 두 번째 인자는 이름에만 쓴다
       APP_ARGS=(--v3.ordering.mode=partition) ;;
  v3b) JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar; PORT=8083; TARGET=v3
       APP_ARGS=(--v3.ordering.mode=watermark --v3.ordering.allowed-lateness=$LATENESS) ;;
  v3s) JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar; PORT=8083; TARGET=v3   # 두 번째 인자 = gap-timeout
       APP_ARGS=(--v3.ordering.mode=sequence --v3.ordering.gap-timeout=$LATENESS) ;;
  v3h) JAR=$ROOT/v3-event/build/libs/v3-event-0.0.1-SNAPSHOT.jar; PORT=8083; TARGET=v3   # 두 번째 인자 = allowed-lateness
       APP_ARGS=(--v3.ordering.mode=hybrid --v3.ordering.allowed-lateness=$LATENESS --v3.ordering.gap-timeout=3s) ;;
  *) echo "unknown config: $CFG" >&2; exit 1 ;;
esac
APP_ARGS+=(${EXTRA_ARGS:-})   # EXTRA_ARGS: 앱 인자 추가 (예: EXTRA_ARGS="--v3.ordering.partition-idle=false")
SIM_JAR=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
# bench/cpu/run.sh와 같은 인자
SIM_ARGS=(--mode=experiment --in=data/golden/seed42-v100 --target=$TARGET --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=10)
SIM_ARGS+=(${SIM_EXTRA_ARGS:-})   # SIM_EXTRA_ARGS: 시뮬레이터 인자 추가 (예: SIM_EXTRA_ARGS="--drop-ratio=0.01")

for p in 8081 8082 8083; do
  if lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1; then echo "port $p in use: stop other apps first" >&2; exit 1; fi
done

for RUN in $(seq 1 "$RUNS"); do
  NAME=$CFG-$LATENESS-r$RUN
  java -jar "$JAR" "${APP_ARGS[@]}" > "$RAW/logs/$NAME-app.log" 2>&1 &
  APP_PID=$!
  trap 'kill $APP_PID 2>/dev/null || true' EXIT
  for _ in $(seq 1 120); do
    curl -sf "localhost:$PORT/actuator/health" | grep -q '"UP"' && break; sleep 1
  done
  curl -sf "localhost:$PORT/actuator/health" | grep -q '"UP"' || { echo "$NAME: app did not start" >&2; exit 1; }
  sleep "$WAIT"
  BG_PID=
  if [ -n "${SIM_BG_CMD:-}" ]; then bash -c "$SIM_BG_CMD" > "$RAW/$NAME-bg.log" 2>&1 & BG_PID=$!; fi
  (cd "$ROOT/simulator" && java -jar "$SIM_JAR" "${SIM_ARGS[@]}") > "$RAW/$NAME-sim.log" 2>&1
  if [ -n "$BG_PID" ]; then wait "$BG_PID" || true; fi
  if [ -n "${POST_SIM_CMD:-}" ]; then NAME=$NAME RAW=$RAW PORT=$PORT bash -c "$POST_SIM_CMD"; fi
  echo "[$(date +%T)] $NAME: $(grep -E '\| reordered \+ c8' "$RAW/$NAME-sim.log" | sed 's/.*\] [^|]*//' | tail -1)"
  kill "$APP_PID"; wait "$APP_PID" 2>/dev/null || true
  trap - EXIT
  sleep 5
done
