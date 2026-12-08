#!/usr/bin/env python3
"""유휴 판정 원인 분리(A~D) 표. 구성마다 RAW_DIR 하나 (bench/tail/raw/{A,B,C,D})

사용: python3 bench/tail/compare.py v3b-15s pre A B C D   (pre = bench/tail/raw 바로 아래의 수정 전 측정)
입력: 각 디렉터리의 {이름}-r1-sim.log, {이름}-chunk_log.csv, {이름}-idle_flush.log (run.sh + dump.sh)
열
- 오탐, 트립: 시뮬레이터 결과 행 / LATE, p50, p99: "[v3] stats" 로그(앱 계산)
- 3초 초과: chunk_log에서 processed_at − produced_at > 3초인 묶음 수 (그중 idle flush ±100ms로 나간 수)
- flush − 파티션 마지막 도착: idle flush 로그 시각 − 그 파티션에서 그 시각 이전 마지막 produced_at (최소~최대)
"""
import csv, json, os, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze import ts, ms  # noqa: E402

BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "raw")


def summarize(d, name):
    row, stats = None, None
    with open(os.path.join(d, f"{name}-r1-sim.log")) as f:
        for line in f:
            if "| reordered + c8" in line:
                row = [c.strip() for c in re.sub(r"^.*?\] [^|]*", "", line).strip().strip("|").split("|")]
            m = re.search(r"\[v3\] stats: (\{.*\})", line)
            if m:
                stats = json.loads(m.group(1))["data"]
    chunks = []
    with open(os.path.join(d, f"{name}-chunk_log.csv")) as f:
        for r in csv.DictReader(f):
            chunks.append((int(r["kafka_partition"]), ts(r["produced_at"]), ts(r["processed_at"])))
    flushes = []
    with open(os.path.join(d, f"{name}-idle_flush.log")) as f:
        for line in f:
            m = re.match(r"(\S+)\s.*idle flush partition=(\d+) chunks=(\d+)", line)
            flushes.append((ts(m.group(1)), int(m.group(2)), int(m.group(3))))
    slow = [c for c in chunks if ms(c[2] - c[1]) > 3000]
    slow_idle = sum(1 for p, _, done in slow if any(fp == p and abs(ms(done - t)) <= 100 for t, fp, _ in flushes))
    gaps = []
    for t, p, _ in flushes:
        before = [prod for cp, prod, _ in chunks if cp == p and prod <= t]
        if before:
            gaps.append(ms(t - max(before)) / 1000)
    rng = f"{min(gaps):.2f}~{max(gaps):.2f}s" if gaps else "–"
    return [row[6], row[9], stats["late"], f"{stats['latencyP50Ms']:,.0f}", f"{stats['latencyP99Ms']:,.0f}",
            f"{len(slow)} ({slow_idle})", len(flushes), sum(n for *_, n in flushes), rng]


def main():
    name, cases = sys.argv[1], sys.argv[2:]
    header = ["구성", "오탐", "트립", "LATE", "p50 ms", "p99 ms", "3초 초과 (idle)", "idle flush 수", "flush된 묶음",
              "flush − 파티션 마지막 도착"]
    print("| " + " | ".join(header) + " |")
    print("|" + "---|" * len(header))
    for c in cases:
        d = BASE if c == "pre" else os.path.join(BASE, c)  # pre = 수정 전 측정 (bench/tail/raw 바로 아래)
        print(f"| {c} | " + " | ".join(map(str, summarize(d, name))) + " |")


if __name__ == "__main__":
    main()
