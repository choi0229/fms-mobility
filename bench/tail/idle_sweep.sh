#!/usr/bin/env bash
# v3-B 유휴 타임아웃 실험: idle-timeout {1s, 1.5s, 2s} × 허용 지연 {10s, 15s} × 3회 = 18실행.
# 실행마다 RAW_DIR을 나눠 run.sh(RUNS=1) → dump.sh → analyze.py.
# 순서: 회차를 바깥 루프로 돌려(1회차 6구성 → 2회차 6구성 → 3회차) 시간에 따른 변화가 한 구성에 몰리지 않게 한다.
#
# 사용 (저장소 루트, 준비는 bench/lateness/run.sh 머리 주석과 같다):
#   bench/tail/idle_sweep.sh
#   python3 bench/tail/idle_report.py
# 결과: bench/tail/raw/idle/{1s,1.5s,2s}/{10s,15s}/r{1,2,3}/
# 1.5s는 Spring Duration이 소수를 받지 않아 1500ms로 넘긴다 (디렉터리 이름만 1.5s)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
for r in 1 2 3; do
  for it in 1s 1.5s 2s; do
    arg=$it; [ "$it" = "1.5s" ] && arg=1500ms
    for l in 10s 15s; do
      dir=$ROOT/bench/tail/raw/idle/$it/$l/r$r
      mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
      RAW_DIR=$dir EXTRA_ARGS="--v3.ordering.idle-timeout=$arg" "$ROOT/bench/lateness/run.sh" v3b "$l" 1
      RAW_DIR=$dir "$ROOT/bench/tail/dump.sh" "v3b-$l"
      RAW_DIR=$dir python3 "$ROOT/bench/tail/analyze.py" "v3b-$l" "${l%s}" > "$dir/analysis.md"
      echo "  -> idle-timeout=$it lateness=$l r$r done"
    done
  done
done
