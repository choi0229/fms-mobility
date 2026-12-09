#!/usr/bin/env bash
# 혼합 재정렬(mode=hybrid, gap-timeout 3s): drop {0, 0.01, 0.03} × allowed-lateness {15s, 20s} × 3회 = 18실행.
# bench/loss/sweep.sh와 같은 방식: 회차를 바깥 루프로(1회차 6실행 → 2회차 → 3회차), 실행마다 RAW_DIR을 나눠 run.sh(RUNS=1) → dump.sh.
# drop 0도 --drop-ratio=0으로 명시한다 (시뮬레이터 기본값과 같다).
#
# 사용 (저장소 루트, 준비는 bench/lateness/run.sh 머리 주석과 같다. 8081~8083이 비어 있어야 한다):
#   bench/hybrid/sweep.sh
#   python3 bench/hybrid/analyze.py
# 결과: bench/hybrid/raw/{0,0.01,0.03}/v3h-{15s,20s}/r{1,2,3}/
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
for r in 1 2 3; do
  for drop in 0 0.01 0.03; do
    for L in 15s 20s; do
      dir=$ROOT/bench/hybrid/raw/$drop/v3h-$L/r$r
      mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
      RAW_DIR=$dir SIM_EXTRA_ARGS="--drop-ratio=$drop" "$ROOT/bench/lateness/run.sh" v3h "$L" 1
      # 실행 결과가 없으면 멈춘다 (없는 실행 뒤에 덤프하면 DB에 남은 이전 chunk_log를 잡는다)
      grep -q '| reordered + c8' "$dir/v3h-$L-r1-sim.log" || { echo "no result row: $dir" >&2; exit 1; }
      RAW_DIR=$dir "$ROOT/bench/tail/dump.sh" "v3h-$L"
      echo "  -> drop=$drop v3h $L r$r done"
    done
  done
done
