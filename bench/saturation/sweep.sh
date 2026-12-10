#!/usr/bin/env bash
# v3 포화 처리량 4a 매트릭스. 회차를 바깥 루프로:
#   회차마다 seed42-v5000 × 모드 {partition, hybrid} × 배치 {c3, c6, 2x3} (6실행) → seed42-v1000 × {partition, hybrid} × c3 (2실행)
#   3회차 = 24실행. 실행 하나 = bench/saturation/drain.sh (멈추면 sweep도 멈춘다)
# 사용: bench/saturation/sweep.sh [회차 목록, 기본 "1 2 3"]
#   python3 bench/saturation/analyze.py > bench/results/saturation.md 용 표
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
for r in ${1:-1 2 3}; do
  for mode in partition hybrid; do
    for place in c3 c6 2x3; do "$ROOT/bench/saturation/drain.sh" v5000 "$mode" "$place" "r$r"; done
  done
  for mode in partition hybrid; do "$ROOT/bench/saturation/drain.sh" v1000 "$mode" c3 "r$r"; done
done
