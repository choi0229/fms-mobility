#!/usr/bin/env bash
# gap-timeout 정지 보정(stall-threshold) 측정. 조건은 bench/lateness/run.sh와 같다 (seed42-v100, reordered chaos seed 1, c8, x10).
# 장애 주입·저장은 bench/dlq와 같다: PAUSE8·STOP8(SIM_BG_CMD), bench/dlq/post.sh(POST_SIM_CMD), bench/dlq/dump.sh.
# 회차를 바깥 루프로(1회차 6실행 → 2회차 → 3회차) = 18실행:
#   B1-hyb     hybrid 20s, 시뮬레이터 시작 8초 뒤 docker pause fms-postgres 5초
#   B2-hyb     hybrid 20s, 시뮬레이터 시작 8초 뒤 docker stop -t 2 → 5초 뒤 docker start (→ ready → healthy)
#   B2-seq-off sequence 3s, B2와 같은 장애, --v3.ordering.stall-threshold=1h (보정 끔)
#   B2-seq-on  sequence 3s, B2와 같은 장애, stall-threshold 기본값
#   reg-hyb    hybrid 20s, 장애 없음, --drop-ratio=0.03 (hybrid.md와 같은 조건)
#   reg-seq    sequence 3s, 장애 없음, --drop-ratio=0.03 (loss.md와 같은 조건)
# 실행 뒤 postgres가 running·unpaused·healthy가 아니면 멈춘다.
# 사용 (저장소 루트, 준비는 bench/lateness/run.sh 머리 주석과 같다. 8081~8083이 비어 있어야 한다):
#   bench/stall/sweep.sh            # 1 2 3회차
#   bench/stall/sweep.sh "1"        # 회차 고르기
#   python3 bench/stall/analyze.py
# 결과: bench/stall/raw/{B1-hyb,B2-hyb,B2-seq-off,B2-seq-on,reg-hyb,reg-seq}/r{1,2,3}/
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NOW='python3 -c "import datetime; print(datetime.datetime.now().astimezone().isoformat(timespec=\"milliseconds\"))"'
PAUSE8="sleep 8; echo pause \$($NOW); docker pause fms-postgres; sleep 5; docker unpause fms-postgres; echo unpause \$($NOW)"
STOP8="sleep 8; echo stop \$($NOW); docker stop -t 2 fms-postgres; echo stopped \$($NOW); sleep 5; echo start \$($NOW); docker start fms-postgres; echo started \$($NOW);
  for i in \$(seq 1 600); do docker exec fms-postgres pg_isready -U root -d fms >/dev/null 2>&1 && break; sleep 0.2; done; echo ready \$($NOW);
  for i in \$(seq 1 120); do [ \"\$(docker inspect -f '{{.State.Health.Status}}' fms-postgres)\" = healthy ] && break; sleep 0.5; done; echo healthy \$($NOW)"
OFF="--v3.ordering.stall-threshold=1h"

one() {   # one {이름} {cfg} {arg} {회차} {앱 인자 추가} {시뮬레이터 인자 추가} {bg cmd}
  local name=$1 cfg=$2 arg=$3 r=$4 extra=$5 simx=$6 bg=$7
  local dir=$ROOT/bench/stall/raw/$name/r$r
  mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
  "$ROOT/bench/dlq/offsets.sh" > "$dir/$cfg-$arg-dlq_before.txt"
  RAW_DIR=$dir EXTRA_ARGS="$extra" SIM_EXTRA_ARGS="$simx" SIM_BG_CMD="$bg" POST_SIM_CMD="$ROOT/bench/dlq/post.sh" \
    "$ROOT/bench/lateness/run.sh" "$cfg" "$arg" 1
  # 결과 행이 없으면 멈춘다 (없는 실행 뒤에 덤프하면 DB에 남은 이전 chunk_log를 잡는다)
  grep -q '| reordered + c8' "$dir/$cfg-$arg-r1-sim.log" || { echo "no result row: $dir" >&2; exit 1; }
  [ "$(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" = "running false healthy" ] \
    || { echo "fms-postgres not running/unpaused/healthy: $(docker inspect -f '{{.State.Status}} {{.State.Paused}} {{.State.Health.Status}}' fms-postgres)" >&2; exit 1; }
  RAW_DIR=$dir "$ROOT/bench/dlq/dump.sh" "$cfg-$arg"
  echo "  -> $name r$r done ($(grep -c '\[reorder\] stall' "$dir/logs/$cfg-$arg-r1-app.log" || true) stall lines)"
}

for r in ${1:-1 2 3}; do
  one B1-hyb     v3h 20s "$r" ""     ""                 "$PAUSE8"
  one B2-hyb     v3h 20s "$r" ""     ""                 "$STOP8"
  one B2-seq-off v3s 3s  "$r" "$OFF" ""                 "$STOP8"
  one B2-seq-on  v3s 3s  "$r" ""     ""                 "$STOP8"
  one reg-hyb    v3h 20s "$r" ""     "--drop-ratio=0.03" ""
  one reg-seq    v3s 3s  "$r" ""     "--drop-ratio=0.03" ""
done
