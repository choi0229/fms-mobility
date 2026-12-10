#!/usr/bin/env bash
# v3 지속 부하 4b 매트릭스. 실행 하나 = bench/sustained/run.sh (멈추면 sweep도 멈춘다)
#   1차: c3 × 배속 {2, 4, 6, 8, 10, 12} × r1
#   2차: c3 × {6, 8, 10, 12} × r2, c6 × {8, 10, 12, 14} × r1
# 사용: bench/sustained/sweep.sh {1|2}
#   python3 bench/sustained/analyze.py > bench/results/sustained.md 용 표
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
case ${1:?1|2} in
  1) for s in 2 4 6 8 10 12; do "$ROOT/bench/sustained/run.sh" c3 "$s" r1; done ;;
  2) for s in 6 8 10 12; do "$ROOT/bench/sustained/run.sh" c3 "$s" r2; done
     for s in 8 10 12 14; do "$ROOT/bench/sustained/run.sh" c6 "$s" r1; done ;;
  *) echo "1|2" >&2; exit 1 ;;
esac
