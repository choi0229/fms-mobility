#!/usr/bin/env bash
# v3 리밸런스 4c 매트릭스: {S0, OUT, TERM, KILL} × 회차. 회차 바깥 루프. 실행 하나 = bench/rebalance/run.sh (멈추면 sweep도 멈춘다)
# 사용: bench/rebalance/sweep.sh [회차 목록, 기본 "1 2 3"]
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
for r in ${1:-1 2 3}; do
  for s in S0 OUT TERM KILL; do "$ROOT/bench/rebalance/run.sh" "$s" "r$r"; done
done
