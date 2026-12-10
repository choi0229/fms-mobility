#!/usr/bin/env python3
"""
통계 상태 확인: 실행 폴더마다 기동 직전 reltuples(pre_start_stats.txt)와 처리 구간의 chunk_log·vehicle_state seq_scan/idx_scan 증가,
처리량, postgres CPU, 10초 구간을 한 줄로.

  python3 bench/saturation/stats_check.py {실행 폴더…}

- 처리 구간 = 첫 processed_at ~ 마지막 processed_at. seq/idx 증가 = 처리 구간 시작 직전 표본 → 끝 직후 표본 (pg_tables.csv, 5초 간격).
- seq 표본당 최대: 그 구간 안 5초 표본 사이 chunk_log seq_scan 증가의 최댓값 (/admin/stats 1회 = chunk_log seq_scan 6, verify는 5초 간격 호출).
"""
import csv, gzip, os, sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pg_timeline import pts  # noqa: E402


def pre(d):
    out = {}
    lines = open(os.path.join(d, "pre_start_stats.txt")).read().splitlines()[2:]
    for l in lines:
        c = l.split("|")
        out[c[0]] = c[2]
    return out


def one(d):
    pr = sorted(pts(c["processed_at"]) for c in csv.DictReader(gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt")))
    a, b = pr[0], pr[-1]
    bins = Counter(int((t - a) // 10) for t in pr)
    cpu = [float(x["cpu_pct"]) for x in csv.DictReader(open(os.path.join(d, "docker.csv"))) if x["name"] == "fms-postgres" and a <= float(x["t"]) <= b]
    rows = list(csv.DictReader(open(os.path.join(d, "pg_tables.csv"))))
    res = {}
    for rel in ("chunk_log", "vehicle_state"):
        s = [x for x in rows if x["relname"] == rel]
        before = [x for x in s if float(x["t"]) <= a][-1]
        after = next(x for x in s if float(x["t"]) >= b)
        win = [x for x in s if float(before["t"]) <= float(x["t"]) <= float(after["t"])]
        res[rel] = (int(after["seq_scan"]) - int(before["seq_scan"]), int(after["idx_scan"]) - int(before["idx_scan"]),
                    max(int(y["seq_scan"]) - int(x["seq_scan"]) for x, y in zip(win, win[1:])))
    return {"n": len(pr), "span": b - a, "thr": len(pr) / (b - a), "cpu_avg": sum(cpu) / len(cpu), "cpu_max": max(cpu),
            "bins": [bins[k] for k in range(max(bins) + 1)], "pre": pre(d), "scan": res}


if __name__ == "__main__":
    print("| 실행 | 기동 직전 reltuples (chunk_log / vehicle_state / trip_event / vehicle_hold) | chunk_log seq + / idx + (처리 구간) | seq 표본당 최대 | vehicle_state seq + / idx + | 처리 구간 | 처리량 | pg CPU 평균 / 최대 | 10초 구간 |")
    print("|---|---|---|---|---|---|---|---|---|")
    for d in sys.argv[1:]:
        d = d.rstrip("/")
        v = one(d)
        p = v["pre"]
        cs, ci, cm = v["scan"]["chunk_log"]
        vs, vi, _ = v["scan"]["vehicle_state"]
        print(f"| {d.split('raw')[-1].lstrip('-/')} | {p.get('chunk_log')} / {p.get('vehicle_state')} / {p.get('trip_event')} / {p.get('vehicle_hold')} | "
              f"{cs:,} / {ci:,} | {cm} | {vs:,} / {vi:,} | {v['span']:.1f}s | {v['thr']:,.0f} | {v['cpu_avg']:.0f} / {v['cpu_max']:.0f} | "
              + ", ".join(f"{x:,}" for x in v["bins"]) + " |")
