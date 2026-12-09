#!/usr/bin/env bash
# v3 DLQ·차량 보류 측정. 조건은 bench/lateness/run.sh와 같다 (seed42-v100, reordered chaos seed 1, c8, x10).
# 실행마다 RAW_DIR을 나눠 run.sh(RUNS=1, POST_SIM_CMD=bench/dlq/post.sh) → bench/dlq/dump.sh.
#   A: 묶음 실패 격리. mode {partition(v3a), watermark 20s(v3b), hybrid 20s(v3h)}, 회차 바깥 루프
#      base = fault 없는 기준 1회, r1~r3 = --v3.fault.fail-chunks=car-007#20,car-023#10:2
#   B: 인프라 장애. hybrid 20s × 3회, 시뮬레이터 시작 30초 뒤 docker pause fms-postgres 5초 → unpause
#      (재생 데이터가 거의 없는 구간에 걸렸다. dlq.md에는 B0으로 남긴다)
#   B1: DB 응답 정지(바쁜 구간). hybrid 20s × 3회, 시뮬레이터 시작 8초 뒤 docker pause fms-postgres 5초 → unpause
#   B2: DB 연결 끊김(바쁜 구간). hybrid 20s × 3회, 시뮬레이터 시작 8초 뒤 docker stop -t 2 fms-postgres → 5초 뒤 docker start
#       → pg_isready가 될 때까지(ready) → healthy가 될 때까지 대기. bg.log에 stop·stopped·start·started·ready·healthy 시각
#   B2b: B2와 같은 조건, FailureClassifier 수정(71ec27a) 뒤 jar로 다시 (B2는 수정 전으로 남긴다)
#   B2c: B2와 같은 조건, 트랜잭션 예외 분류·로그 스택(60b34c4) 뒤 jar로 다시
#   B2d: B2와 같은 조건, expireGaps 맨 앞 pollReady(24c3e6e) 뒤 jar로 1회
#   실행 뒤 postgres가 running·unpaused·healthy가 아니면 멈춘다
#   C: 역직렬화 실패. hybrid 20s × 1회, 시뮬레이터 시작 30초 뒤 telemetry 토픽에 key=car-050, value=not-json 1건
# 사용 (저장소 루트, 준비는 bench/lateness/run.sh 머리 주석과 같다. 8081~8083이 비어 있어야 한다):
#   bench/dlq/sweep.sh A;  bench/dlq/sweep.sh B;  bench/dlq/sweep.sh C;  bench/dlq/sweep.sh B1;  bench/dlq/sweep.sh B2
#   bench/dlq/sweep.sh B2 r1      # B1·B2는 두 번째 인자로 실행을 고를 수 있다 (기본 r1 r2 r3)
#   python3 bench/dlq/analyze.py
# 결과: bench/dlq/raw/{A,B,B1,B2,B2b,B2c,B2d,C}/{구성}/{base,r1,r2,r3}/
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
FAULT="--v3.fault.fail-chunks=car-007#20,car-023#10:2"
NOW='python3 -c "import datetime; print(datetime.datetime.now().astimezone().isoformat(timespec=\"milliseconds\"))"'
PAUSE="sleep 30; echo pause \$($NOW); docker pause fms-postgres; sleep 5; docker unpause fms-postgres; echo unpause \$($NOW)"
PAUSE8="sleep 8; echo pause \$($NOW); docker pause fms-postgres; sleep 5; docker unpause fms-postgres; echo unpause \$($NOW)"
STOP8="sleep 8; echo stop \$($NOW); docker stop -t 2 fms-postgres; echo stopped \$($NOW); sleep 5; echo start \$($NOW); docker start fms-postgres; echo started \$($NOW);
  for i in \$(seq 1 600); do docker exec fms-postgres pg_isready -U root -d fms >/dev/null 2>&1 && break; sleep 0.2; done; echo ready \$($NOW);
  for i in \$(seq 1 120); do [ \"\$(docker inspect -f '{{.State.Health.Status}}' fms-postgres)\" = healthy ] && break; sleep 0.5; done; echo healthy \$($NOW)"
INJECT="sleep 30; echo inject \$($NOW); echo 'car-050:not-json' | docker exec -i fms-kafka kafka-console-producer --bootstrap-server localhost:9092 --topic telemetry --property parse.key=true --property key.separator=:; echo injected \$($NOW)"

one() {   # one {phase} {cfg} {arg} {run} {extra app args} {bg cmd}
  local phase=$1 cfg=$2 arg=$3 run=$4 extra=$5 bg=$6
  local dir=$ROOT/bench/dlq/raw/$phase/$cfg-$arg/$run
  mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
  "$ROOT/bench/dlq/offsets.sh" > "$dir/$cfg-$arg-dlq_before.txt"
  RAW_DIR=$dir EXTRA_ARGS="$extra" SIM_BG_CMD="$bg" POST_SIM_CMD="$ROOT/bench/dlq/post.sh" \
    "$ROOT/bench/lateness/run.sh" "$cfg" "$arg" 1
  # 결과 행이 없으면 멈춘다 (없는 실행 뒤에 덤프하면 DB에 남은 이전 chunk_log를 잡는다)
  grep -q '| reordered + c8' "$dir/$cfg-$arg-r1-sim.log" || { echo "no result row: $dir" >&2; exit 1; }
  [ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] \
    || { echo "fms-postgres not running/unpaused/healthy: $(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" >&2; exit 1; }
  RAW_DIR=$dir "$ROOT/bench/dlq/dump.sh" "$cfg-$arg"
  echo "  -> $phase $cfg $arg $run done"
}

case ${1:?A|B|C|B1|B2|B2b|B2c|B2d} in
  A) for run in base r1 r2 r3; do
       for c in "v3a na" "v3b 20s" "v3h 20s"; do
         set -- $c
         if [ "$run" = base ]; then one A "$1" "$2" "$run" "" ""; else one A "$1" "$2" "$run" "$FAULT" ""; fi
       done
     done ;;
  B) for run in r1 r2 r3; do one B v3h 20s "$run" "" "$PAUSE"; done ;;
  C) one C v3h 20s r1 "" "$INJECT" ;;
  B1) for run in ${2:-r1 r2 r3}; do one B1 v3h 20s "$run" "" "$PAUSE8"; done ;;
  B2) for run in ${2:-r1 r2 r3}; do one B2 v3h 20s "$run" "" "$STOP8"; done ;;
  B2b) for run in ${2:-r1 r2 r3}; do one B2b v3h 20s "$run" "" "$STOP8"; done ;;
  B2c) for run in ${2:-r1 r2 r3}; do one B2c v3h 20s "$run" "" "$STOP8"; done ;;
  B2d) for run in ${2:-r1}; do one B2d v3h 20s "$run" "" "$STOP8"; done ;;
esac
