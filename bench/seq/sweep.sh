#!/usr/bin/env bash
# v3 시퀀스 재정렬(mode=sequence): gap-timeout {500ms, 1s, 3s} × 3회 = 9실행.
# 회차를 바깥 루프로 돌린다(1회차 3구성 → 2회차 → 3회차). 실행마다 RAW_DIR을 나눠 run.sh(RUNS=1) → dump.sh.
#
# 사용 (저장소 루트, 준비는 bench/lateness/run.sh 머리 주석과 같다. 8081~8083이 비어 있어야 한다):
#   bench/seq/sweep.sh
#   python3 bench/seq/analyze.py        # 실행마다 analysis.md + 종합 표(표준 출력)
# 결과: bench/seq/raw/{500ms,1s,3s}/r{1,2,3}/  (v3s-{gap}-r1-sim.log, -chunk_log.csv, -gap_timeout.log, -idle_flush.log)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
for r in 1 2 3; do
  for gap in 500ms 1s 3s; do
    dir=$ROOT/bench/seq/raw/$gap/r$r
    mkdir -p "$dir/logs"; echo '*' > "$dir/logs/.gitignore"
    RAW_DIR=$dir "$ROOT/bench/lateness/run.sh" v3s "$gap" 1
    # 실행 결과가 없으면 멈춘다 (없는 실행 뒤에 덤프하면 DB에 남은 이전 chunk_log를 잡는다)
    grep -q '| reordered + c8' "$dir/v3s-$gap-r1-sim.log" || { echo "no result row: $dir" >&2; exit 1; }
    RAW_DIR=$dir "$ROOT/bench/tail/dump.sh" "v3s-$gap"
    echo "  -> gap-timeout=$gap r$r done"
  done
done
