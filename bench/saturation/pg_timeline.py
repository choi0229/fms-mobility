#!/usr/bin/env python3
"""
2c: 처리 10초 구간별로 처리량·postgres CPU·테이블별 seq_scan/idx_scan 증가분·autoanalyze 시점·pg_stat_activity를 나란히 출력.

  python3 bench/saturation/pg_timeline.py {run_dir…}

- 구간 0 = 그 실행의 첫 processed_at (analyze.py의 10초 구간과 같은 기준).
- seq/idx 증가분: 구간 안에 든 pg_tables.csv 표본들 사이 증가 합 (구간 경계에 걸친 5초는 끝 표본이 든 구간에 넣음).
- autoanalyze/autovacuum: autoanalyze_count·autovacuum_count가 늘어난 표본에서 last_autoanalyze·last_autovacuum 시각을 구간 기준 초로.
- n_live: 구간 끝 직전 표본의 n_live_tup.
- pg CPU: docker.csv fms-postgres cpu_pct 구간 평균.
- activity: pg_stat_activity 표본(5초)마다 state='active' 연결 수의 구간 평균과, active 연결 wait_event 상위.
"""
import csv, gzip, os, sys
from collections import Counter, defaultdict
from datetime import datetime

TABLES = ("chunk_log", "vehicle_state", "trip_event", "vehicle_hold")


def pts(s):   # postgres timestamptz text -> epoch
    s = s.strip()
    if not s:
        return None
    if s.endswith("+00"):
        s = s[:-3]
    if "." in s:
        head, frac = s.split(".")
        s = head + "." + frac.ljust(6, "0")[:6]
    return datetime.fromisoformat(s + "+00:00").timestamp()


def run(d):
    procs = []
    with gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt") as f:
        for c in csv.DictReader(f):
            procs.append(pts(c["processed_at"]))
    procs.sort()
    t0 = procs[0]
    b = lambda t: int((t - t0) // 10)
    nb = b(procs[-1]) + 1
    thr = Counter(b(t) for t in procs)

    cpu = defaultdict(list)
    for r in csv.DictReader(open(os.path.join(d, "docker.csv"))):
        if r["name"] == "fms-postgres" and float(r["t"]) >= t0:
            cpu[b(float(r["t"]))].append(float(r["cpu_pct"]))

    samples = defaultdict(list)   # rel -> [(t, row)]
    for r in csv.DictReader(open(os.path.join(d, "pg_tables.csv"))):
        samples[r["relname"]].append((float(r["t"]), r))
    seq = defaultdict(Counter); idx = defaultdict(Counter); live = defaultdict(dict); events = defaultdict(list)
    for rel in TABLES:
        s = samples.get(rel, [])
        for (ta, a), (tb, bb) in zip(s, s[1:]):
            if tb >= t0:
                k = b(tb)
                seq[rel][k] += int(bb["seq_scan"]) - int(a["seq_scan"])
                idx[rel][k] += int(bb["idx_scan"]) - int(a["idx_scan"])
            for cnt, at, tag in (("autoanalyze_count", "last_autoanalyze", "AA"), ("autovacuum_count", "last_autovacuum", "AV")):
                if int(bb[cnt]) > int(a[cnt]):
                    e = pts(bb[at])
                    events[rel].append((tag, None if e is None else e - t0, int(bb[cnt]) - int(a[cnt])))
        for t, r in s:
            if t >= t0:
                live[rel][b(t)] = int(r["n_live_tup"])

    act = defaultdict(list); waits = defaultdict(Counter)
    by_t = defaultdict(list)
    for r in csv.DictReader(open(os.path.join(d, "pg_activity.csv"))):
        by_t[float(r["t"])].append(r)
    for t, rows in by_t.items():
        if t < t0:
            continue
        k = b(t)
        act[k].append(sum(int(r["count"]) for r in rows if r["state"] == "active"))
        for r in rows:
            if r["state"] == "active":
                waits[k][(r["wait_event_type"] + ":" + r["wait_event"]) if r["wait_event_type"] else "CPU(no wait)"] += int(r["count"])

    print(f"\n### {d}\n")
    print(f"처리 {len(procs):,}개, 구간 {procs[-1] - t0:.1f}s\n")
    hdr = ["구간", "처리", "pg CPU%", "active 평균", "active wait 상위"]
    for rel in TABLES:
        hdr += [f"{rel} seq", f"{rel} idx"]
    hdr += [f"{rel} n_live" for rel in ("chunk_log", "vehicle_state")]
    print("| " + " | ".join(hdr) + " |")
    print("|" + "---|" * len(hdr))
    for k in range(nb):
        c = cpu.get(k, [])
        a = act.get(k, [])
        w = ", ".join(f"{n} {v}" for n, v in waits[k].most_common(2))
        row = [f"{k * 10}s", f"{thr[k]:,}", f"{sum(c) / len(c):.0f}" if c else "-", f"{sum(a) / len(a):.1f}" if a else "-", w or "-"]
        for rel in TABLES:
            row += [f"{seq[rel][k]:,}", f"{idx[rel][k]:,}"]
        row += [f"{live[rel].get(k, '-'):,}" if isinstance(live[rel].get(k), int) else "-" for rel in ("chunk_log", "vehicle_state")]
        print("| " + " | ".join(row) + " |")
    print("\nautoanalyze(AA)/autovacuum(AV) 시점 (첫 processed_at 기준 초, 처리 시작 전 것 포함):\n")
    for rel in TABLES:
        ev = sorted(events[rel], key=lambda e: (e[1] is None, e[1]))
        print(f"- {rel}: " + (", ".join(f"{tag} {('?' if s is None else f'{s:.1f}s')}" + (f"(+{n})" if n > 1 else "") for tag, s, n in ev) or "없음"))


if __name__ == "__main__":
    for d in sys.argv[1:]:
        run(d.rstrip("/"))
