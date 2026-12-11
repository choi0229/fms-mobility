#!/usr/bin/env bash
# hybrid gap-timeout을 워터마크 마지막 전진 뒤부터 세는 변경(c5df012)의 회귀 확인. bench/stall/sweep.sh와 같은 방식·같은 조건:
#   reg-hyb: hybrid 20s, 장애 없음, --drop-ratio=0.03 × 3 (hybrid.md와 비교)
#   B2-hyb:  hybrid 20s, 시뮬레이터 시작 8초 뒤 docker stop -t 2 → 5초 뒤 docker start × 1 (stall.md B2-hyb와 비교)
# 사용: bench/hybrid-backlog/run.sh;  python3 bench/hybrid-backlog/analyze.py
#   환경 변수: OUT_DIR(결과 위치, 저장소 루트 기준, 기본 bench/hybrid-backlog/raw), REG_RUNS(기본 "1 2 3"), B2_RUNS(기본 "1")
#   분석은 RAW=$OUT_DIR python3 bench/hybrid-backlog/analyze.py
# 결과: $OUT_DIR/{reg-hyb/r1~r3, B2-hyb/r1}/
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT_DIR=${OUT_DIR:-bench/hybrid-backlog/raw}
NOW='python3 -c "import datetime; print(datetime.datetime.now().astimezone().isoformat(timespec=\"milliseconds\"))"'
STOP8="sleep 8; echo stop \$($NOW); docker stop -t 2 fms-postgres; echo stopped \$($NOW); sleep 5; echo start \$($NOW); docker start fms-postgres; echo started \$($NOW);
  for i in \$(seq 1 600); do docker exec fms-postgres pg_isready -U root -d fms >/dev/null 2>&1 && break; sleep 0.2; done; echo ready \$($NOW);
  for i in \$(seq 1 120); do [ \"\$(docker inspect -f '{{.State.Health.Status}}' fms-postgres)\" = healthy ] && break; sleep 0.5; done; echo healthy \$($NOW)"
one() {   # one {이름} {회차} {시뮬레이터 인자 추가} {bg cmd}
  local name=$1 r=$2 simx=$3 bg=$4
  local dir=$ROOT/$OUT_DIR/$name/r$r
  mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
  "$ROOT/bench/dlq/offsets.sh" > "$dir/v3h-20s-dlq_before.txt"
  RAW_DIR=$dir EXTRA_ARGS="" SIM_EXTRA_ARGS="$simx" SIM_BG_CMD="$bg" POST_SIM_CMD="$ROOT/bench/dlq/post.sh" \
    "$ROOT/bench/lateness/run.sh" v3h 20s 1
  grep -q '| reordered + c8' "$dir/v3h-20s-r1-sim.log" || { echo "no result row: $dir" >&2; exit 1; }
  [ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] \
    || { echo "fms-postgres not running/unpaused/healthy" >&2; exit 1; }
  RAW_DIR=$dir "$ROOT/bench/dlq/dump.sh" v3h-20s
  echo "  -> $name r$r done"
}
for r in ${REG_RUNS-1 2 3}; do one reg-hyb "$r" "--drop-ratio=0.03" ""; done
for r in ${B2_RUNS-1}; do one B2-hyb "$r" "" "$STOP8"; done
