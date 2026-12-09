#!/usr/bin/env python3
"""혼합 재정렬(mode=hybrid) 분석. bench/hybrid/sweep.sh 결과 + loss.md 비교 구성 → 마크다운 (표준 출력)

사용: python3 bench/hybrid/analyze.py
입력
  hybrid    : bench/hybrid/raw/{drop}/v3h-{L}/r{n}/ (v3h-{L}-r1-sim.log, -chunk_log.csv, -gap_timeout.log, -gap_watermark.log)
  비교 인용 : bench/loss/analyze.py의 sources() — watermark 20s, sequence 3s (drop 0·0.01·0.03)
정의 (bench/loss/analyze.py와 같다. 포기 = gap timeout 또는 gap watermark 로그)
- 포기 번호: 로그 "gap {timeout|watermark} {차량} skip #a~#b"의 번호 → 유실(chunk_log 없음) / 도착(chunk_log 있음, 그중 LATE)
- 유실 뒤 막힘: 100ms 넘게 기다린 묶음 중 processed_at이 그 차량의 포기 로그 ±100ms 안이고
  그 포기가 건너뛴 번호에 유실 번호가 있는 것
- 추가 확인(sequence 3s drop 0.03): 최대 지연 상위 10개 묶음마다 produced ~ processed(+0.1s) 사이 그 차량의 gap timeout 수.
  2 이상이면 같은 차량의 빈 번호 포기를 두 번 이상 연달아 기다린 것. 경과 = gap timeout 시각 − 기다림 시작(top_chunks 참고)
"""
import csv, importlib.util, json, os, re, statistics, sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "bench", "tail"))
from analyze import ts, ms, pct  # noqa: E402

_spec = importlib.util.spec_from_file_location("loss_analyze", os.path.join(ROOT, "bench", "loss", "analyze.py"))
loss = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(loss)

DROPS = ["0", "0.01", "0.03"]
RUNS = [1, 2, 3]
CONFIGS = [("v3b-20s", "watermark 20s (idle 1.5s)", "loss"), ("v3s-3s", "sequence gap 3s", "loss"),
           ("v3h-15s", "hybrid 15s (gap 3s)", "hybrid"), ("v3h-20s", "hybrid 20s (gap 3s)", "hybrid")]


def sources(drop, cfg, r):
    """(sim.log, chunk_log.csv, [포기 로그…])"""
    if cfg.startswith("v3h"):
        d = os.path.join(ROOT, "bench", "hybrid", "raw", drop, cfg, f"r{r}")
        return (os.path.join(d, f"{cfg}-r1-sim.log"), os.path.join(d, f"{cfg}-chunk_log.csv"),
                [os.path.join(d, f"{cfg}-gap_timeout.log"), os.path.join(d, f"{cfg}-gap_watermark.log")])
    sim, ch, gp = loss.sources(drop, cfg, r)
    return sim, ch, [gp] if gp else []


def read_chunks(chunk_csv):
    chunks = []
    with open(chunk_csv) as f:
        for c in csv.DictReader(f):
            chunks.append({"vehicle": c["vehicle_id"], "seq": int(c["chunk_seq"]), "produced": ts(c["produced_at"]),
                           "processed": ts(c["processed_at"]), "status": c["status"]})
    t0 = min(c["produced"] for c in chunks)
    for c in chunks:
        c["lat"] = ms(c["processed"] - c["produced"])
        c["d_s"] = ms(c["processed"] - t0) / 1000
    return chunks, t0


def read_gaps(paths, t0):
    gaps = []
    for p in paths:
        if os.path.exists(p):
            with open(p) as f:
                for line in f:
                    m = re.match(r"(\S+)\s.*gap (timeout|watermark) (\S+) skip #(\d+)~#(\d+)", line)
                    if m:
                        gaps.append({"t": ms(ts(m.group(1)) - t0) / 1000, "reason": m.group(2), "vehicle": m.group(3),
                                     "seqs": range(int(m.group(4)), int(m.group(5)) + 1)})
    gaps.sort(key=lambda g: g["t"])
    return gaps


def load(drop, cfg, r, golden):
    sim, ch, gap_logs = sources(drop, cfg, r)
    if not os.path.exists(sim):
        return None
    v = loss.load(sim, ch, None, golden)   # 결과 행·stats·최대 지연·유실 번호 수·100ms 초과
    if v is None or not gap_logs:
        return v
    chunks, t0 = read_chunks(ch)
    by_key = {(c["vehicle"], c["seq"]): c for c in chunks}
    lost = golden - set(by_key)
    gaps = read_gaps(gap_logs, t0)
    for reason in ("timeout", "watermark"):
        gs = [g for g in gaps if g["reason"] == reason]
        arrived = [by_key[(g["vehicle"], s)] for g in gs for s in g["seqs"] if (g["vehicle"], s) in by_key]
        v[reason] = {"n": len(gs), "lost": sum(1 for g in gs for s in g["seqs"] if (g["vehicle"], s) in lost),
                     "arrived": len(arrived), "late": sum(c["status"] == "LATE" for c in arrived)}
    lost_gap_times = defaultdict(list)
    for g in gaps:
        if any((g["vehicle"], s) in lost for s in g["seqs"]):
            lost_gap_times[g["vehicle"]].append(g["t"])
    v["behind"] = sorted(c["lat"] for c in chunks
                         if c["lat"] > 100 and any(abs(t - c["d_s"]) <= 0.1 for t in lost_gap_times[c["vehicle"]]))
    skipped = {(g["vehicle"], s) for g in gaps for s in g["seqs"]}
    v["lost_not_skipped"] = len(lost - skipped)
    v["chunks"], v["gaps"], v["lost"] = chunks, gaps, lost
    return v


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(map(str, r)) + " |")
    print()


agg, dist = loss.agg, loss.dist


def give_up(x):
    return f"{x['n']} ({x['lost']} / {x['arrived']} ({x['late']}))"


def top_chunks(v, n=10):
    """최대 지연 상위 n개 묶음. 각 묶음이 생산된 뒤 풀릴 때까지(produced ~ processed + 0.1s) 그 차량에 일어난 포기와,
    포기마다 기다림 시작 → 포기까지 경과(s). 기다림 시작 = max(기다린 첫 묶음 #b+1의 produced, 그 차량이 #a 앞을 마지막으로 처리·포기한 시각)"""
    t0 = min(c["produced"] for c in v["chunks"])
    seqs = defaultdict(dict)
    for c in v["chunks"]:
        seqs[c["vehicle"]][c["seq"]] = c
    by_vehicle = defaultdict(list)
    for g in v["gaps"]:
        by_vehicle[g["vehicle"]].append(g)
    out = []
    for c in sorted(v["chunks"], key=lambda c: -c["lat"])[:n]:
        prod = ms(c["produced"] - t0) / 1000
        mine = seqs[c["vehicle"]]
        gs = [g for g in by_vehicle[c["vehicle"]] if prod <= g["t"] <= c["d_s"] + 0.1]
        for g in gs:
            a, b = g["seqs"][0], g["seqs"][-1]
            first = mine.get(b + 1)
            starts = [ms(first["produced"] - t0) / 1000] if first else []
            starts += [x["d_s"] for k, x in mine.items() if k < a and x["d_s"] <= g["t"]]
            starts += [x["t"] for x in by_vehicle[c["vehicle"]] if x["t"] < g["t"]]
            g["elapsed"] = g["t"] - max(starts) if starts else None
        out.append((c, gs))
    return out


def main():
    golden = set()
    with open(loss.GOLDEN) as f:
        for line in f:
            d = json.loads(line)
            golden.add((d["vehicleId"], int(d["chunkSeq"])))
    data = {}
    for drop in DROPS:
        for cfg, _, _ in CONFIGS:
            for r in RUNS:
                v = load(drop, cfg, r, golden)
                if v:
                    data[(drop, cfg, r)] = v
    label = {c: l for c, l, _ in CONFIGS}
    hybrid = [c for c, _, k in CONFIGS if k == "hybrid"]

    def has_gap(cfg):
        return not cfg.startswith("v3b")

    print("### 회차별 (hybrid)\n")
    rows = []
    for drop in DROPS:
        for cfg in hybrid:
            for r in RUNS:
                v = data.get((drop, cfg, r))
                if not v:
                    continue
                rows.append([drop, label[cfg], f"r{r}", v["dropped"], f"{v['missing']:.1f}%", v["fp"], f"{v['trip']:.1f}%",
                             v["late"], f"{v['p50']:,.1f}", f"{v['p99']:,.0f}", f"{v['max_lat']:,.0f}", f"{v['wait']:,}",
                             give_up(v["timeout"]), give_up(v["watermark"]), v["n100"], len(v["behind"]), dist(v["behind"])])
    table(["drop", "구성", "회차", "유실", "누락률", "오탐", "트립", "LATE", "p50 ms", "p99 ms", "최대 지연 ms", "완료 대기 ms",
           "포기 timeout (번호: 유실 / 도착 (LATE))", "포기 watermark (번호: 유실 / 도착 (LATE))", "100ms 초과",
           "유실 뒤 막힘", "막힘 지연 ms (최소 ~ 중앙 ~ 최대)"], rows)

    print("### 구성별 요약 (3회 평균, 다르면 최소~최대. watermark 20s·sequence 3s는 loss.md 원시 데이터)\n")
    rows = []
    for cfg, _, _ in CONFIGS:
        for drop in DROPS:
            vs = [data[(drop, cfg, r)] for r in RUNS if (drop, cfg, r) in data]
            if not vs:
                continue
            g = has_gap(cfg)
            behind_all = sorted(x for v in vs for x in v.get("behind", []))
            rows.append([label[cfg], drop, agg([v["dropped"] for v in vs]), agg([v["missing"] for v in vs], "{:.1f}%"),
                         agg([v["fp"] for v in vs]), agg([v["trip"] for v in vs], "{:.1f}%"), agg([v["late"] for v in vs]),
                         agg([v["p50"] for v in vs], "{:,.1f}"), agg([v["p99"] for v in vs]), agg([v["max_lat"] for v in vs]),
                         agg([v["wait"] for v in vs]),
                         agg([v["timeout"]["n"] for v in vs]) if g else "–",
                         agg([v["watermark"]["n"] for v in vs]) if g else "–",
                         agg([v["timeout"]["lost"] + v["watermark"]["lost"] for v in vs]) if g else "–",
                         agg([v["timeout"]["arrived"] + v["watermark"]["arrived"] for v in vs]) if g else "–",
                         agg([v["timeout"]["late"] + v["watermark"]["late"] for v in vs]) if g else "–",
                         agg([v["n100"] for v in vs]) if g else "–",
                         agg([len(v["behind"]) for v in vs]) if g else "–", dist(behind_all) if g else "–"])
    table(["구성", "drop", "유실", "누락률", "오탐", "트립", "LATE", "p50 ms", "p99 ms", "최대 지연 ms", "완료 대기 ms",
           "포기 timeout", "포기 watermark", "포기 번호 중 유실", "포기 번호 중 도착", "그중 LATE", "100ms 초과",
           "유실 뒤 막힘", "막힘 지연 ms (3회 합, 최소 ~ 중앙 ~ 최대)"], rows)

    print("### 포기 이유별 (hybrid, 3회 평균, 다르면 최소~최대)\n")
    rows = []
    for cfg in hybrid:
        for drop in DROPS:
            vs = [data[(drop, cfg, r)] for r in RUNS if (drop, cfg, r) in data]
            for reason in ("timeout", "watermark"):
                if vs:
                    rows.append([label[cfg], drop, reason, agg([v[reason]["n"] for v in vs]),
                                 agg([v[reason]["lost"] for v in vs]), agg([v[reason]["arrived"] for v in vs]),
                                 agg([v[reason]["late"] for v in vs])])
    table(["구성", "drop", "이유", "포기 횟수", "포기 번호 중 유실", "포기 번호 중 도착", "그중 LATE"], rows)

    print("### 유실 번호 확인\n")
    rows = []
    for drop in DROPS[1:]:
        for cfg in hybrid:
            for r in RUNS:
                v = data.get((drop, cfg, r))
                if v:
                    rows.append([drop, label[cfg], f"r{r}", v["dropped"], v["lost_seq"], v["lost_not_skipped"]])
    table(["drop", "구성", "회차", "시뮬레이터 유실", "chunk_log에 없는 번호", "그중 포기되지 않은 번호"], rows)
    for drop in DROPS[1:]:
        for cfg in hybrid:
            v = data.get((drop, cfg, 1))
            if v:
                skipped = {(g["vehicle"], s) for g in v["gaps"] for s in g["seqs"]}
                ns = sorted(v["lost"] - skipped)
                last = {}
                for veh, s in golden:
                    last[veh] = max(last.get(veh, -1), s)
                print(f"- {drop} {label[cfg]} r1 포기되지 않은 유실 번호: "
                      + ", ".join(f"{a}#{b}{'' if last[a] == b else ' (마지막 아님)'}" for a, b in ns))
    print()

    print("### 추가 확인: sequence 3s drop 0.03, 최대 지연 상위 10개 묶음\n")
    rows = []
    for r in RUNS:
        v = data.get(("0.03", "v3s-3s", r))
        if not v:
            continue
        for rank, (c, gs) in enumerate(top_chunks(v), 1):
            desc = " → ".join(f"{g['t']:.1f}s #{g['seqs'][0]}~#{g['seqs'][-1]}"
                              + ("(유실)" if all((g["vehicle"], s) in v["lost"] for s in g["seqs"]) else
                                 "(일부 유실)" if any((g["vehicle"], s) in v["lost"] for s in g["seqs"]) else "(도착)")
                              for g in gs) or "–"
            el = ", ".join(f"{g['elapsed']:.2f}" if g["elapsed"] is not None else "?" for g in gs) or "–"
            rows.append([f"r{r}", rank, f"{c['vehicle']}#{c['seq']}", f"{c['lat']:,.0f}", len(gs), el, desc])
    table(["회차", "순위", "묶음", "지연 ms", "막힌 동안 그 차량의 gap timeout 수", "기다림 시작 → gap timeout 경과 s", "gap timeout (첫 produced 기준 시각, 건너뛴 번호)"], rows)


if __name__ == "__main__":
    main()
