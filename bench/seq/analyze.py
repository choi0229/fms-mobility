#!/usr/bin/env python3
"""v3 시퀀스 재정렬(mode=sequence) 분석. bench/seq/sweep.sh 결과 → 실행마다 analysis.md + 종합 표(표준 출력)

사용: python3 bench/seq/analyze.py
입력: bench/seq/raw/{gap}/r{n}/v3s-{gap}-r1-sim.log, -chunk_log.csv, -gap_timeout.log (run.sh + dump.sh)
출력: bench/seq/raw/{gap}/r{n}/analysis.md (그 실행의 1~4 전체), 표준 출력(종합)

정의
- t0 = 그 실행의 produced_at 최솟값(재생 시작). 시각은 t0 기준 초
- 지연 = processed_at − produced_at (chunk_log). p50·p99·late는 "[v3] stats"(앱 계산), 완료 대기 = "processed … after replay"
- 막은 묶음: 같은 차량에서 chunk_seq가 더 작고 produced_at이 더 늦은 묶음 중 produced_at이 가장 늦은 것
  막힌 시간 = 막은 묶음 produced_at − 이 묶음 produced_at
- 해제: processed_at이 그 차량의 gap timeout 로그 시각 ±100ms 안이면 "gap timeout", 아니면 "앞 번호 도착"
- gap timeout 표: 로그 "[reorder] gap timeout {차량} skip #a~#b"의 a~b 번호마다 chunk_log의 produced_at·status·processed_at
"""
import csv, glob, json, os, re, statistics, sys
from collections import defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tail"))
from analyze import ts, ms, pct  # noqa: E402

BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "raw")
GAPS = ["500ms", "1s", "3s"]
WAIT_MS = 100


def md_table(header, rows):
    out = ["| " + " | ".join(map(str, header)) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join(map(str, r)) + " |" for r in rows]
    return "\n".join(out) + "\n"


def load(d, gap):
    name = f"v3s-{gap}"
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
            chunks.append({"vehicle": c["vehicle_id"], "seq": int(c["chunk_seq"]), "part": int(c["kafka_partition"]),
                           "offset": int(c["kafka_offset"]), "produced": ts(c["produced_at"]),
                           "processed": ts(c["processed_at"]), "status": c["status"]})
    t0 = min(c["produced"] for c in chunks)
    for c in chunks:
        c["lat"] = ms(c["processed"] - c["produced"])
        c["p_s"] = ms(c["produced"] - t0) / 1000
        c["d_s"] = ms(c["processed"] - t0) / 1000
    gaps = []
    path = os.path.join(d, f"{name}-gap_timeout.log")
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                m = re.match(r"(\S+)\s.*gap timeout (\S+) skip #(\d+)~#(\d+)", line)
                gaps.append({"t": ms(ts(m.group(1)) - t0) / 1000, "vehicle": m.group(2), "a": int(m.group(3)), "b": int(m.group(4))})
    return {"fp": int(row[6]), "trip": row[9], "missing": row[3], "late": stats["late"], "p50": stats["latencyP50Ms"],
            "p99": stats["latencyP99Ms"], "wait": wait, "chunks": chunks, "gaps": gaps}


def analyze(v):
    by_vehicle = defaultdict(list)
    for c in v["chunks"]:
        by_vehicle[c["vehicle"]].append(c)
    by_key = {(c["vehicle"], c["seq"]): c for c in v["chunks"]}
    gap_times = defaultdict(list)
    for g in v["gaps"]:
        gap_times[g["vehicle"]].append(g["t"])
    waited = []
    for c in sorted(v["chunks"], key=lambda c: c["p_s"]):
        if c["lat"] <= WAIT_MS:
            continue
        blockers = [b for b in by_vehicle[c["vehicle"]] if b["seq"] < c["seq"] and b["produced"] > c["produced"]]
        blk = max(blockers, key=lambda b: b["produced"]) if blockers else None
        released = "gap timeout" if any(abs(t - c["d_s"]) <= 0.1 for t in gap_times[c["vehicle"]]) else "앞 번호 도착"
        waited.append({"c": c, "blk": blk, "blocked_ms": ms(blk["produced"] - c["produced"]) if blk else None, "released": released})
    skipped = []
    for g in v["gaps"]:
        for s in range(g["a"], g["b"] + 1):
            x = by_key.get((g["vehicle"], s))
            skipped.append({"g": g, "seq": s, "x": x})
    return waited, skipped


def run_md(gap, r, v, waited, skipped):
    lat = sorted(c["lat"] for c in v["chunks"])
    out = [f"# v3s gap-timeout {gap} r{r}\n",
           md_table(["오탐", "트립", "누락률", "LATE", "p50 ms", "p99 ms", "gap timeout", "완료 대기 ms"],
                    [[v["fp"], v["trip"], v["missing"], v["late"], f"{v['p50']:,.0f}", f"{v['p99']:,.0f}", len(v["gaps"]), f"{v['wait']:,}"]]),
           "## 지연 분포 (chunk_log)\n",
           md_table(["묶음", "> 100ms", "> 1s", "> 3s", "최대 ms", "p50 ms", "p99 ms"],
                    [[len(lat), sum(x > 100 for x in lat), sum(x > 1000 for x in lat), sum(x > 3000 for x in lat),
                      f"{lat[-1]:,.0f}", f"{pct(lat, .5):,.0f}", f"{pct(lat, .99):,.0f}"]]),
           f"## 100ms 넘게 기다린 묶음 ({len(waited)}개)\n",
           md_table(["차량#번호", "파티션", "produced", "지연 ms", "막은 묶음", "막은 묶음 produced", "막힌 시간 ms", "지연 − 막힌 시간 ms", "해제", "상태"],
                    [[f"{w['c']['vehicle']}#{w['c']['seq']}", w["c"]["part"], f"+{w['c']['p_s']:.2f}s", f"{w['c']['lat']:,.0f}",
                      f"#{w['blk']['seq']}" if w["blk"] else "**없음**", f"+{w['blk']['p_s']:.2f}s" if w["blk"] else "",
                      f"{w['blocked_ms']:,.0f}" if w["blk"] else "", f"{w['c']['lat'] - w['blocked_ms']:,.0f}" if w["blk"] else "",
                      w["released"], w["c"]["status"]] for w in waited]),
           f"## gap timeout ({len(v['gaps'])}번)\n",
           md_table(["로그 시각", "차량", "건너뛴 번호", "그 번호 produced", "produced − 로그", "그 번호 processed", "상태"],
                    [[f"+{s['g']['t']:.2f}s", s["g"]["vehicle"], f"#{s['seq']}",
                      f"+{s['x']['p_s']:.2f}s" if s["x"] else "(chunk_log 없음)",
                      f"{s['x']['p_s'] - s['g']['t']:+.2f}s" if s["x"] else "",
                      f"+{s['x']['d_s']:.2f}s" if s["x"] else "", s["x"]["status"] if s["x"] else ""] for s in skipped])]
    return "\n".join(out)


def rng(vals, fmt="{:,.0f}"):
    lo, hi, m = min(vals), max(vals), statistics.mean(vals)
    return fmt.format(m) if fmt.format(lo) == fmt.format(hi) else f"{fmt.format(m)} ({fmt.format(lo)}~{fmt.format(hi)})"


def main():
    runs = {}
    for gap in GAPS:
        for d in sorted(glob.glob(os.path.join(BASE, gap, "r*"))):
            if not os.path.exists(os.path.join(d, f"v3s-{gap}-chunk_log.csv")):
                continue
            r = int(os.path.basename(d)[1:])
            v = load(d, gap)
            waited, skipped = analyze(v)
            with open(os.path.join(d, "analysis.md"), "w") as f:
                f.write(run_md(gap, r, v, waited, skipped))
            lat = [c["lat"] for c in v["chunks"]]
            v.update(waited=waited, skipped=skipped, n100=sum(x > 100 for x in lat), n1s=sum(x > 1000 for x in lat),
                     n3s=sum(x > 3000 for x in lat), maxlat=max(lat))
            runs[(gap, r)] = v

    print("### 회차별\n")
    print(md_table(["gap-timeout", "회차", "오탐", "트립", "누락률", "LATE", "p50 ms", "p99 ms", "> 100ms", "> 1s", "> 3s", "최대 지연 ms",
                    "gap timeout", "완료 대기 ms"],
                   [[g, f"r{r}", v["fp"], v["trip"], v["missing"], v["late"], f"{v['p50']:,.1f}", f"{v['p99']:,.0f}", v["n100"], v["n1s"],
                     v["n3s"], f"{v['maxlat']:,.0f}", len(v["gaps"]), f"{v['wait']:,}"] for (g, r), v in sorted(runs.items(), key=lambda x: (GAPS.index(x[0][0]), x[0][1]))]))

    print("### 구성별 요약 (3회 평균, 다르면 최소~최대)\n")
    rows = []
    for g in GAPS:
        vs = [v for (gg, _), v in runs.items() if gg == g]
        if not vs:
            continue
        rows.append([g, len(vs), rng([v["fp"] for v in vs]), rng([float(v["trip"].rstrip("%")) for v in vs], "{:.1f}%"),
                     rng([float(v["missing"].rstrip("%")) for v in vs], "{:.1f}%"), rng([v["late"] for v in vs]),
                     rng([v["p50"] for v in vs], "{:,.1f}"), rng([v["p99"] for v in vs]), rng([v["n100"] for v in vs]),
                     rng([v["n1s"] for v in vs]), rng([v["n3s"] for v in vs]), rng([v["maxlat"] for v in vs]),
                     rng([len(v["gaps"]) for v in vs]), rng([v["wait"] for v in vs])])
    print(md_table(["gap-timeout", "회차 수", "오탐", "트립", "누락률", "LATE", "p50 ms", "p99 ms", "> 100ms", "> 1s", "> 3s", "최대 지연 ms",
                    "gap timeout", "완료 대기 ms"], rows))

    print("### 100ms 넘게 기다린 묶음: 막은 묶음 요약 (회차별)\n")
    rows = []
    for (g, r), v in sorted(runs.items(), key=lambda x: (GAPS.index(x[0][0]), x[0][1])):
        w = v["waited"]
        withb = [x for x in w if x["blk"]]
        diff = sorted(x["c"]["lat"] - x["blocked_ms"] for x in withb)
        rows.append([g, f"r{r}", len(w), len(withb), len(w) - len(withb), sum(x["released"] == "gap timeout" for x in w),
                     f"{diff[0]:,.0f} ~ {pct(diff, .5):,.0f} ~ {diff[-1]:,.0f}" if diff else "–",
                     f"{max(x['blocked_ms'] for x in withb):,.0f}" if withb else "–"])
    print(md_table(["gap-timeout", "회차", "100ms 초과", "막은 묶음 있음", "막은 묶음 없음", "gap timeout으로 해제",
                    "지연 − 막힌 시간 ms (최소 ~ 중앙 ~ 최대)", "막힌 시간 최대 ms"], rows))

    print("### 막은 묶음 없이 100ms 넘게 기다린 묶음 (전 회차)\n")
    rows = [[g, f"r{r}", f"{x['c']['vehicle']}#{x['c']['seq']}", x["c"]["part"], f"+{x['c']['p_s']:.2f}s", f"{x['c']['lat']:,.0f}",
             x["released"], x["c"]["status"]]
            for (g, r), v in sorted(runs.items(), key=lambda x: (GAPS.index(x[0][0]), x[0][1])) for x in v["waited"] if not x["blk"]]
    print(md_table(["gap-timeout", "회차", "차량#번호", "파티션", "produced", "지연 ms", "해제", "상태"], rows) if rows else "없음\n")

    print("### gap timeout 요약 (회차별)\n")
    rows = []
    for (g, r), v in sorted(runs.items(), key=lambda x: (GAPS.index(x[0][0]), x[0][1])):
        sk = v["skipped"]
        if not sk:
            rows.append([g, f"r{r}", 0, 0, "–", "–", "–", "–"])
            continue
        arrived = [x for x in sk if x["x"]]
        after = sorted(x["x"]["p_s"] - x["g"]["t"] for x in arrived)
        status = defaultdict(int)
        for x in arrived:
            status[x["x"]["status"]] += 1
        rows.append([g, f"r{r}", len(v["gaps"]), len(sk), f"{len(arrived)} / {len(sk) - len(arrived)}",
                     sum(1 for d in after if d < 0), f"{after[0]:+.2f} ~ {pct(after, .5):+.2f} ~ {after[-1]:+.2f}",
                     ", ".join(f"{k} {n}" for k, n in sorted(status.items()))])
    print(md_table(["gap-timeout", "회차", "gap timeout", "건너뛴 번호", "나중에 도착 / 없음", "로그보다 먼저 produced",
                    "produced − 로그 s (최소 ~ 중앙 ~ 최대)", "건너뛴 번호의 상태"], rows))

    print("### gap timeout (전 회차)\n")
    rows = [[g, f"r{r}", f"+{s['g']['t']:.2f}s", s["g"]["vehicle"], f"#{s['seq']}",
             f"+{s['x']['p_s']:.2f}s" if s["x"] else "(없음)", f"{s['x']['p_s'] - s['g']['t']:+.2f}s" if s["x"] else "",
             f"+{s['x']['d_s']:.2f}s" if s["x"] else "", s["x"]["status"] if s["x"] else ""]
            for (g, r), v in sorted(runs.items(), key=lambda x: (GAPS.index(x[0][0]), x[0][1])) for s in v["skipped"]]
    print(md_table(["gap-timeout", "회차", "로그 시각", "차량", "건너뛴 번호", "그 번호 produced", "produced − 로그", "그 번호 processed", "상태"], rows)
          if rows else "없음\n")


if __name__ == "__main__":
    main()
