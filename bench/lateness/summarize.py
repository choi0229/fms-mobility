#!/usr/bin/env python3
"""bench/lateness/raw/*-sim.log → 구성 × 허용 지연 표 (마크다운, 표준 출력) + raw/summary.csv

사용: python3 bench/lateness/summarize.py

시뮬레이터 로그에서 읽는 것
- 결과 행: | 조건 | 역순 도착 | 전송 실패 | 누락률 | 중복률 | 순서 오류율 | 오탐 | Precision | Recall | 트립 완전 일치율 |
- v2: "[v2] chunk status: {json}" → data.counts.LATE, data.latencyP50Ms, data.latencyP99Ms (/admin/flush 직후)
- v3: "[v3] stats: {json}"        → data.late, data.latencyP50Ms, data.latencyP99Ms (처리 완료 대기 직후)
"""
import csv, glob, json, os, re, statistics
from collections import defaultdict

RAW = os.environ.get("RAW_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "raw")  # RAW_DIR로 바꿀 수 있다
LABELS = {"v2": "v2 (배치 1초)", "v3b": "v3-B (watermark)"}
COLS = [("late", "LATE", 0), ("missing", "누락률 %", 1), ("fp", "오탐", 0), ("precision", "Precision %", 1),
        ("recall", "Recall %", 1), ("trip", "트립 일치율 %", 1), ("p50", "p50 ms", 0), ("p99", "p99 ms", 0)]


def seconds(lateness):
    return float(lateness.rstrip("s"))


def parse(path):
    row, stats = None, None
    with open(path) as f:
        for line in f:
            if "| reordered + c8" in line:
                row = [c.strip() for c in re.sub(r"^.*?\] [^|]*", "", line).strip().strip("|").split("|")]
            m = re.search(r"\[(v2)\] chunk status: (\{.*\})|\[(v3)\] stats: (\{.*\})", line)
            if m:
                stats = json.loads(m.group(2) or m.group(4))["data"]
    if row is None or stats is None:
        raise SystemExit(f"{path}: 결과 행 또는 stats 로그 없음")
    pct = lambda s: float(s.rstrip("%"))
    late = stats["counts"]["LATE"] if "counts" in stats else stats["late"]
    return {"late": late, "missing": pct(row[3]), "fp": int(row[6]), "precision": pct(row[7]), "recall": pct(row[8]),
            "trip": pct(row[9]), "p50": stats["latencyP50Ms"], "p99": stats["latencyP99Ms"], "row": "| " + " | ".join(row) + " |"}


def fmt(v, d):
    return f"{v:,.{d}f}"


def agg(values, d):
    m, lo, hi = statistics.mean(values), min(values), max(values)
    if fmt(lo, d) == fmt(hi, d):
        return fmt(m, d)
    return f"{fmt(m, d)} ({fmt(lo, d)}~{fmt(hi, d)})"


def main():
    runs = defaultdict(dict)  # (cfg, lateness) -> run -> values
    for path in sorted(glob.glob(os.path.join(RAW, "*-sim.log"))):
        cfg, lateness, run = re.match(r"(.+?)-([\d.]+s)-r(\d+)-sim\.log$", os.path.basename(path)).groups()
        runs[(cfg, lateness)][int(run)] = parse(path)
    keys = sorted(runs, key=lambda k: (list(LABELS).index(k[0]), seconds(k[1])))

    with open(os.path.join(RAW, "summary.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["config", "allowed_lateness", "run", *(k for k, _, _ in COLS)])
        for k in keys:
            for run, v in sorted(runs[k].items()):
                w.writerow([k[0], k[1], run, *(v[c] for c, _, _ in COLS)])

    header = ["구성", "허용 지연", "회차"] + [t for _, t, _ in COLS]
    print("| " + " | ".join(header) + " |")
    print("|" + "---|" * len(header))
    for cfg, lateness in keys:
        rs = runs[(cfg, lateness)]
        for run, v in sorted(rs.items()):
            print(f"| {LABELS[cfg]} | {lateness} | r{run} | " + " | ".join(fmt(v[c], d) for c, _, d in COLS) + " |")
        print(f"| **{LABELS[cfg]}** | **{lateness}** | **{len(rs)}회** | "
              + " | ".join(agg([v[c] for v in rs.values()], d) for c, _, d in COLS) + " |")

    print("\n결과 행 원문")
    for k in keys:
        for run, v in sorted(runs[k].items()):
            print(f"- {LABELS[k[0]]} {k[1]} r{run}: `{v['row']}`")


if __name__ == "__main__":
    main()
