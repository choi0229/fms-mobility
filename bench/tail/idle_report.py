#!/usr/bin/env python3
"""유휴 타임아웃 실험 표 (bench/tail/idle_sweep.sh 결과) → 마크다운 (표준 출력)

사용: python3 bench/tail/idle_report.py
입력: bench/tail/raw/idle/{1s,1.5s,2s}/{10s,15s}/r{1,2,3}/ 의 v3b-{10s,15s}-r1-sim.log, -chunk_log.csv, -idle_flush.log
출력: 표준 출력 + bench/tail/raw/idle/outlier-*.csv (이상치 회차의 1초 구간 시계열 전체)

정의
- t0 = 그 실행의 produced_at 최솟값(재생 시작). 시각은 모두 t0 기준 초
- 지연 = processed_at − produced_at. 최대 지연·3초 초과 수는 chunk_log 기준. p50·p99·LATE는 "[v3] stats"(앱 계산)
- 완료 대기 = 시뮬레이터 "processed 3248/3248 in …ms after replay"
- flush 분류: flush 시각을 포함하는 그 파티션의 도착 공백(직전 produced_at ~ 다음 produced_at)이
    3초 이상이거나 다음 도착이 없으면 "끊김", 3초 미만이면 "유입 중"
- 도착 간격: 파티션 안에서 produced_at 순(같으면 offset 순) 연속 레코드 사이 간격
- 이상치: p99가 같은 구성 다른 두 회차의 최댓값보다 1초 이상 큰 회차
    지연 시계열: produced_at 1초 구간별 지연 최대값
    처리 간격: 파티션마다 kafka_offset 순으로 연속 레코드의 processed_at 차이. 뒤 레코드의 processed_at 1초 구간에 넣고 최대값
    비교 기준: 같은 구성에서 p99가 가장 작은 회차
"""
import bisect, csv, json, os, re, sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze import ts, ms, pct  # noqa: E402

BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "raw", "idle")
IDLES = ["1s", "1.5s", "2s"]
LATES = ["10s", "15s", "20s"]  # 20s는 idle-timeout 1.5s(기본값)만 측정
RUNS = [1, 2, 3]
GAP_S = 3.0


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(map(str, r)) + " |")
    print()


def load(it, l, r):
    d = os.path.join(BASE, it, l, f"r{r}")
    name = f"v3b-{l}"
    row = stats = wait = None
    with open(os.path.join(d, f"{name}-r1-sim.log")) as f:
        for line in f:
            if "| reordered + c8" in line:
                row = [c.strip() for c in re.sub(r"^.*?\] [^|]*", "", line).strip().strip("|").split("|")]
            m = re.search(r"\[v3\] stats: (\{.*\})", line)
            if m:
                stats = json.loads(m.group(1))["data"]
            m = re.search(r"processed \d+/\d+ in (\d+)ms after replay", line)
            if m:
                wait = int(m.group(1))
    chunks = []
    with open(os.path.join(d, f"{name}-chunk_log.csv")) as f:
        for c in csv.DictReader(f):
            chunks.append({"part": int(c["kafka_partition"]), "offset": int(c["kafka_offset"]),
                           "produced": ts(c["produced_at"]), "processed": ts(c["processed_at"])})
    flushes = []
    with open(os.path.join(d, f"{name}-idle_flush.log")) as f:
        for line in f:
            m = re.match(r"(\S+)\s.*idle flush partition=(\d+) chunks=(\d+)", line)
            flushes.append((ts(m.group(1)), int(m.group(2)), int(m.group(3))))
    t0 = min(c["produced"] for c in chunks)
    for c in chunks:
        c["lat"] = ms(c["processed"] - c["produced"])
        c["p_s"] = ms(c["produced"] - t0) / 1000
        c["d_s"] = ms(c["processed"] - t0) / 1000
    by_part = defaultdict(list)
    for c in sorted(chunks, key=lambda c: (c["produced"], c["offset"])):
        by_part[c["part"]].append(c)
    fl = []
    for t, p, n in flushes:
        s = ms(t - t0) / 1000
        times = [c["p_s"] for c in by_part[p]]
        i = bisect.bisect_right(times, s)
        prev = times[i - 1] if i > 0 else None
        nxt = times[i] if i < len(times) else None
        gap = None if prev is None or nxt is None else nxt - prev
        kind = "끊김" if gap is None or gap >= GAP_S else "유입 중"
        fl.append({"s": s, "part": p, "n": n, "kind": kind, "since": None if prev is None else s - prev, "gap": gap})
    return {"fp": int(row[6]), "trip": row[9], "late": stats["late"], "p50": stats["latencyP50Ms"], "p99": stats["latencyP99Ms"],
            "max": max(c["lat"] for c in chunks), "slow": sum(c["lat"] > 3000 for c in chunks), "flush": fl, "wait": wait,
            "chunks": chunks, "by_part": by_part}


def main():
    data = {(it, l, r): load(it, l, r) for it in IDLES for l in LATES for r in RUNS
            if os.path.exists(os.path.join(BASE, it, l, f"r{r}", f"v3b-{l}-chunk_log.csv"))}
    configs = [(it, l) for l in LATES for it in IDLES if any((it, l, r) in data for r in RUNS)]

    print("### 표 1. 구성 × 회차\n")
    rows = []
    for it, l in configs:
        for r in RUNS:
            if (it, l, r) not in data:
                continue
            v = data[(it, l, r)]
            k = sum(f["kind"] == "끊김" for f in v["flush"])
            rows.append([l, it, f"r{r}", v["fp"], v["trip"], v["late"], f"{v['p50']:,.0f}", f"{v['p99']:,.0f}", f"{v['max']:,.0f}",
                         v["slow"], f"{len(v['flush'])} ({k} / {len(v['flush']) - k})", f"{v['wait']:,}"])
    table(["허용 지연", "idle-timeout", "회차", "오탐", "트립", "LATE", "p50 ms", "p99 ms", "최대 지연 ms", "3초 초과",
           "idle flush (끊김 / 유입 중)", "완료 대기 ms"], rows)

    print("### 표 2. idle flush 목록 (t0 기준 초, 파티션×chunks, 분류)\n")
    print("분류: 끊김 = flush 시각을 포함하는 그 파티션의 도착 공백이 3초 이상(또는 이후 도착 없음), 유입 중 = 3초 미만. "
          "괄호 = flush − 그 파티션 직전 도착(초)\n")
    for it, l in configs:
        print(f"#### 허용 지연 {l}, idle-timeout {it}\n")
        lists = {r: sorted(data[(it, l, r)]["flush"], key=lambda f: f["s"]) for r in RUNS if (it, l, r) in data}
        n = max(len(x) for x in lists.values())
        rows = []
        for i in range(n):
            cells = []
            for r in RUNS:
                fs = lists.get(r, [])
                if i < len(fs):
                    f = fs[i]
                    mark = "**유입 중**" if f["kind"] == "유입 중" else "끊김"
                    cells.append(f"+{f['s']:.2f} P{f['part']}×{f['n']} {mark} ({f['since']:.2f})")
                else:
                    cells.append("")
            rows.append([i + 1] + cells)
        table(["#"] + [f"r{r}" for r in RUNS], rows)

    print("### 표 3. 파티션별 도착 간격 (3초 미만 간격만, 허용 지연 10s · idle-timeout 1s · r1)\n")
    v = data.get(("1s", "10s", 1))
    if v:
        rows = []
        allg = []
        for p in sorted(v["by_part"]):
            rs = v["by_part"][p]
            g = sorted((b["p_s"] - a["p_s"]) * 1000 for a, b in zip(rs, rs[1:]) if b["p_s"] - a["p_s"] < GAP_S)
            long_ = sum(1 for a, b in zip(rs, rs[1:]) if b["p_s"] - a["p_s"] >= GAP_S)
            allg += g
            rows.append([p, len(rs), len(g), f"{pct(g, .5):,.0f}", f"{pct(g, .99):,.0f}", f"{g[-1]:,.0f}", long_])
        allg.sort()
        rows.append(["전체", sum(len(x) for x in v["by_part"].values()), len(allg), f"{pct(allg, .5):,.0f}",
                     f"{pct(allg, .99):,.0f}", f"{allg[-1]:,.0f}", "–"])
        table(["파티션", "묶음", "간격 수 (<3초)", "p50 ms", "p99 ms", "최대 ms", "3초 이상 간격 수"], rows)

    print("### 이상치 추적\n")
    found = False
    for it, l in configs:
        runs = [r for r in RUNS if (it, l, r) in data]
        for r in runs:
            others = [data[(it, l, o)]["p99"] for o in runs if o != r]
            if not others or data[(it, l, r)]["p99"] - max(others) < 1000:
                continue
            found = True
            ref = min((o for o in runs if o != r), key=lambda o: data[(it, l, o)]["p99"])
            print(f"#### 허용 지연 {l}, idle-timeout {it}, r{r} (p99 {data[(it, l, r)]['p99']:,.0f}ms, "
                  f"다른 회차 {' / '.join(f'{x:,.0f}' for x in others)}ms) — 비교 기준 r{ref}\n")
            series = {}
            for run in (r, ref):
                v = data[(it, l, run)]
                lat = defaultdict(float)
                for c in v["chunks"]:
                    lat[int(c["p_s"])] = max(lat[int(c["p_s"])], c["lat"])
                gap = defaultdict(float)
                gap_part = {}
                for p, rs in v["by_part"].items():
                    by_off = sorted(rs, key=lambda c: c["offset"])
                    for a, b in zip(by_off, by_off[1:]):
                        g = ms(b["processed"] - a["processed"])
                        k = int(b["d_s"])
                        if g > gap[k]:
                            gap[k] = g; gap_part[k] = p
                series[run] = (lat, gap, gap_part)
            secs = sorted(set().union(*(set(s[0]) | set(s[1]) for s in series.values())))
            out = os.path.join(BASE, f"outlier-{l}-{it}-r{r}.csv")
            with open(out, "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["sec", f"r{r}_lat_max_ms", f"r{r}_proc_gap_max_ms", f"r{r}_proc_gap_part",
                            f"r{ref}_lat_max_ms", f"r{ref}_proc_gap_max_ms"])
                for s in secs:
                    a, b = series[r], series[ref]
                    w.writerow([s, f"{a[0].get(s, 0):.0f}", f"{a[1].get(s, 0):.0f}", a[2].get(s, ""),
                                f"{b[0].get(s, 0):.0f}", f"{b[1].get(s, 0):.0f}"])
            rows = []
            for s in secs:
                a, b = series[r], series[ref]
                if max(a[0].get(s, 0), b[0].get(s, 0)) > 2500 or max(a[1].get(s, 0), b[1].get(s, 0)) > 1000:
                    rows.append([f"{s}~{s + 1}s", f"{a[0].get(s, 0):,.0f}", f"{a[1].get(s, 0):,.0f}" + (f" (P{a[2][s]})" if s in a[2] else ""),
                                 f"{b[0].get(s, 0):,.0f}", f"{b[1].get(s, 0):,.0f}"])
            print(f"지연 최대 > 2.5초 또는 처리 간격 최대 > 1초인 1초 구간만 (전체: `{os.path.relpath(out)}`)\n")
            table(["구간", f"r{r} 지연 최대 ms (produced 기준)", f"r{r} 처리 간격 최대 ms (processed 기준)",
                   f"r{ref} 지연 최대 ms", f"r{ref} 처리 간격 최대 ms"], rows)
    if not found:
        print("p99가 같은 구성 다른 회차보다 1초 이상 큰 회차 없음\n")


if __name__ == "__main__":
    main()
