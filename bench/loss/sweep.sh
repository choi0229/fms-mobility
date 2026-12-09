#!/usr/bin/env bash
# 유실(drop-ratio) 조건 비교: drop {0.01, 0.03} × 구성 {v2 10s, v3b 20s, v3s 3s, v3s 1s} × 3회 = 24실행.
# 회차를 바깥 루프로(1회차 8실행 → 2회차 → 3회차). 실행마다 RAW_DIR을 나눠 run.sh(RUNS=1) → (v3만) dump.sh.
# drop 0 기준값은 기존 측정을 인용한다 (bench/results/loss.md 참고).
#
# 사용 (저장소 루트, 준비는 bench/lateness/run.sh 머리 주석과 같다. 8081~8083이 비어 있어야 한다):
#   bench/loss/sweep.sh
#   python3 bench/loss/analyze.py
# 결과: bench/loss/raw/{0.01,0.03}/{v2-10s,v3b-20s,v3s-3s,v3s-1s}/r{1,2,3}/
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
CONFIGS=("v2 10s" "v3b 20s" "v3s 3s" "v3s 1s")
for r in 1 2 3; do
  for drop in 0.01 0.03; do
    for c in "${CONFIGS[@]}"; do
      set -- $c; cfg=$1; arg=$2
      dir=$ROOT/bench/loss/raw/$drop/$cfg-$arg/r$r
      mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
      RAW_DIR=$dir SIM_EXTRA_ARGS="--drop-ratio=$drop" "$ROOT/bench/lateness/run.sh" "$cfg" "$arg" 1
      # 실행 결과가 없으면 멈춘다 (없는 실행 뒤에 덤프하면 DB에 남은 이전 chunk_log를 잡는다)
      grep -q '| reordered + c8' "$dir/$cfg-$arg-r1-sim.log" || { echo "no result row: $dir" >&2; exit 1; }
      if [ "$cfg" != v2 ]; then RAW_DIR=$dir "$ROOT/bench/tail/dump.sh" "$cfg-$arg"; fi
      echo "  -> drop=$drop $cfg $arg r$r done"
    done
  done
done
