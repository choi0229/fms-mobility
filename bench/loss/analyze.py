#!/usr/bin/env python3
"""유실(drop-ratio) 비교 분석. bench/loss/sweep.sh 결과 + drop 0 기준(기존 원시 데이터) → 마크다운 (표준 출력)

사용: python3 bench/loss/analyze.py
입력
  drop 0.01·0.03: bench/loss/raw/{drop}/{구성}/r{n}/ ({구성}-r1-sim.log, v3는 -chunk_log.csv, -gap_timeout.log)
  drop 0 (기존 측정):
    v2-10s  : bench/lateness/raw/v2-10s-r{n}-sim.log                (v2-lateness.md)
    v3b-20s : bench/tail/raw/idle/1.5s/20s/r{n}/                     (v3b-tail.md 유휴 타임아웃, idle 1.5s)
    v3s-3s  : bench/seq/raw/3s/r{n}/,  v3s-1s: bench/seq/raw/1s/r{n}/ (v3-sequence.md)
정의
- 유실 수: 시뮬레이터 "[chaos] dropped N/M" (없으면 0)
- 유실 번호(v3): 골든 데이터의 (차량, 번호) 중 chunk_log에 없는 것
- 누락 개수(약): 누락률 × 정답 이벤트 600 (결과 행이 소수 1자리 %라 ±0.3개)
- 지연·최대 지연: v3는 chunk_log processed_at − produced_at. p50·p99·LATE는 앱 stats (v2 "[v2] chunk status", v3 "[v3] stats")
- 완료 대기: v3 시뮬레이터 "processed … after replay" (v2는 없음)
- gap timeout(v3s): 로그 "gap timeout {차량} skip #a~#b"의 번호 → 유실(chunk_log 없음) / 도착(chunk_log 있음, 상태)
- 유실 뒤에서 막힘(v3s): 100ms 넘게 기다린 묶음 중 processed_at이 그 차량의 gap timeout 로그 ±100ms 안이고
  그 gap timeout이 건너뛴 번호에 유실 번호가 있는 것
"""
import csv, json, os, re, statistics, sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "bench", "tail"))
from analyze import ts, ms, pct  # noqa: E402

GOLDEN = os.path.join(ROOT, "simulator", "data", "golden", "seed42-v100", "telemetry.jsonl")
TRUTH_EVENTS = 600
CONFIGS = [("v2-10s", "v2 배치, 허용 지연 10s"), ("v3b-20s", "watermark 20s (idle 1.5s)"),
           ("v3s-3s", "sequence gap 3s"), ("v3s-1s", "sequence gap 1s")]
DROPS = ["0", "0.01", "0.03"]
RUNS = [1, 2, 3]


def sources(drop, cfg, r):
    """(sim.log, chunk_log.csv 또는 None, gap_timeout.log 또는 None)"""
    if drop != "0":
        d = os.path.join(ROOT, "bench", "loss", "raw", drop, cfg, f"r{r}")
        return (os.path.join(d, f"{cfg}-r1-sim.log"),
                None if cfg.startswith("v2") else os.path.join(d, f"{cfg}-chunk_log.csv"),
                os.path.join(d, f"{cfg}-gap_timeout.log") if cfg.startswith("v3s") else None)
    if cfg == "v2-10s":
        return os.path.join(ROOT, "bench", "lateness", "raw", f"v2-10s-r{r}-sim.log"), None, None
    if cfg == "v3b-20s":
        d = os.path.join(ROOT, "bench", "tail", "raw", "idle", "1.5s", "20s", f"r{r}")
        return os.path.join(d, "v3b-20s-r1-sim.log"), os.path.join(d, "v3b-20s-chunk_log.csv"), None
    gap = cfg.split("-")[1]
    d = os.path.join(ROOT, "bench", "seq", "raw", gap, f"r{r}")
    return (os.path.join(d, f"v3s-{gap}-r1-sim.log"), os.path.join(d, f"v3s-{gap}-chunk_log.csv"),
            os.path.join(d, f"v3s-{gap}-gap_timeout.log"))


def load(sim, chunk_csv, gap_log, golden_keys):
    row = stats = None
    wait = None
    dropped = 0
    with open(sim) as f:
        for line in f:
            if "| reordered + c8" in line:
                row = [c.strip() for c in re.sub(r"^.*?\] [^|]*", "", line).strip().strip("|").split("|")]
            m = re.search(r"\[v[23]\] (?:stats|chunk status): (\{.*\})", line)
            if m:
                stats = json.loads(m.group(1))["data"]
            m = re.search(r"processed \d+/\d+ in (\d+)ms after replay", line)
            if m:
                wait = int(m.group(1))
            m = re.search(r"\[chaos\] dropped (\d+)/(\d+)", line)
            if m:
                dropped = int(m.group(1))
    if row is None or stats is None:
        return None  # 진행 중이거나 실패한 실행
    v = {"missing": float(row[3].rstrip("%")), "fp": int(row[6]), "trip": float(row[9].rstrip("%")),
         "late": stats["counts"]["LATE"] if "counts" in stats else stats["late"],
         "p50": stats["latencyP50Ms"], "p99": stats["latencyP99Ms"], "wait": wait, "dropped": dropped}
    v["missing_n"] = v["missing"] / 100 * TRUTH_EVENTS
    if not chunk_csv:
        return v
    chunks = []
    with open(chunk_csv) as f:
        for c in csv.DictReader(f):
            chunks.append({"vehicle": c["vehicle_id"], "seq": int(c["chunk_seq"]), "produced": ts(c["produced_at"]),
                           "processed": ts(c["processed_at"]), "status": c["status"]})
    t0 = min(c["produced"] for c in chunks)
    for c in chunks:
        c["lat"] = ms(c["processed"] - c["produced"])
        c["d_s"] = ms(c["processed"] - t0) / 1000
    have = {(c["vehicle"], c["seq"]) for c in chunks}
    lost = golden_keys - have
    v.update(max_lat=max(c["lat"] for c in chunks), lost_seq=len(lost), n100=sum(c["lat"] > 100 for c in chunks))
    if gap_log is None:
        return v
    by_key = {(c["vehicle"], c["seq"]): c for c in chunks}
    gaps = []
    if os.path.exists(gap_log):
        with open(gap_log) as f:
            for line in f:
                m = re.match(r"(\S+)\s.*gap timeout (\S+) skip #(\d+)~#(\d+)", line)
                gaps.append({"t": ms(ts(m.group(1)) - t0) / 1000, "vehicle": m.group(2),
                             "seqs": range(int(m.group(3)), int(m.group(4)) + 1)})
    skipped_lost = sum(1 for g in gaps for s in g["seqs"] if (g["vehicle"], s) in lost)
    skipped_arrived = [by_key[(g["vehicle"], s)] for g in gaps for s in g["seqs"] if (g["vehicle"], s) in by_key]
    lost_gap_times = defaultdict(list)
    for g in gaps:
        if any((g["vehicle"], s) in lost for s in g["seqs"]):
            lost_gap_times[g["vehicle"]].append(g["t"])
    behind = sorted(c["lat"] for c in chunks
                    if c["lat"] > 100 and any(abs(t - c["d_s"]) <= 0.1 for t in lost_gap_times[c["vehicle"]]))
    v.update(gap_n=len(gaps), skipped_lost=skipped_lost, skipped_arrived=len(skipped_arrived),
             skipped_arrived_late=sum(c["status"] == "LATE" for c in skipped_arrived), behind=behind,
             lost_not_skipped=len(lost) - skipped_lost)
    return v


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(map(str, r)) + " |")
    print()


def agg(vals, fmt="{:,.0f}"):
    vals = [x for x in vals if x is not None]
    if not vals:
        return "–"
    lo, hi, m = min(vals), max(vals), statistics.mean(vals)
    return fmt.format(m) if fmt.format(lo) == fmt.format(hi) else f"{fmt.format(m)} ({fmt.format(lo)}~{fmt.format(hi)})"


def dist(xs):
    return f"{xs[0]:,.0f} ~ {pct(xs, .5):,.0f} ~ {xs[-1]:,.0f}" if xs else "–"


def main():
    golden = set()
    with open(GOLDEN) as f:
        for line in f:
            d = json.loads(line)
            golden.add((d["vehicleId"], int(d["chunkSeq"])))
    data = {}
    for drop in DROPS:
        for cfg, _ in CONFIGS:
            for r in RUNS:
                sim, ch, gp = sources(drop, cfg, r)
                if os.path.exists(sim):
                    v = load(sim, ch, gp, golden)
                    if v:
                        data[(drop, cfg, r)] = v
    label = dict(CONFIGS)

    print("### 회차별\n")
    rows = []
    for drop in DROPS:
        for cfg, _ in CONFIGS:
            for r in RUNS:
                v = data.get((drop, cfg, r))
                if not v:
                    continue
                s = cfg.startswith("v3s")
                rows.append([drop, label[cfg], f"r{r}", v["dropped"], f"{v['missing']:.1f}%", v["fp"], f"{v['trip']:.1f}%", v["late"],
                             f"{v['p50']:,.1f}", f"{v['p99']:,.0f}", f"{v['max_lat']:,.0f}" if "max_lat" in v else "–",
                             f"{v['wait']:,}" if v["wait"] is not None else "–",
                             v["gap_n"] if s else "–",
                             f"{v['skipped_lost']} / {v['skipped_arrived']} ({v['skipped_arrived_late']})" if s else "–",
                             v["n100"] if s else "–",
                             f"{len(v['behind'])}" if s else "–", dist(v["behind"]) if s else "–"])
    table(["drop", "구성", "회차", "유실", "누락률", "오탐", "트립", "LATE", "p50 ms", "p99 ms", "최대 지연 ms", "완료 대기 ms",
           "gap timeout", "건너뛴 번호: 유실 / 도착 (그중 LATE)", "100ms 초과", "유실 뒤 막힘", "막힘 지연 ms (최소 ~ 중앙 ~ 최대)"], rows)

    print("### 구성별 요약 (3회 평균, 다르면 최소~최대)\n")
    rows = []
    for cfg, _ in CONFIGS:
        for drop in DROPS:
            vs = [data[(drop, cfg, r)] for r in RUNS if (drop, cfg, r) in data]
            if not vs:
                continue
            s = cfg.startswith("v3s")
            behind_all = sorted(x for v in vs for x in v.get("behind", []))
            rows.append([label[cfg], drop, agg([v["dropped"] for v in vs]), agg([v["missing"] for v in vs], "{:.1f}%"),
                         agg([v["fp"] for v in vs]), agg([v["trip"] for v in vs], "{:.1f}%"), agg([v["late"] for v in vs]),
                         agg([v["p50"] for v in vs], "{:,.1f}"), agg([v["p99"] for v in vs]), agg([v.get("max_lat") for v in vs]),
                         agg([v["wait"] for v in vs]), agg([v["gap_n"] for v in vs]) if s else "–",
                         agg([v["skipped_lost"] for v in vs]) if s else "–", agg([v["skipped_arrived"] for v in vs]) if s else "–",
                         agg([len(v["behind"]) for v in vs]) if s else "–", dist(behind_all) if s else "–"])
    table(["구성", "drop", "유실", "누락률", "오탐", "트립", "LATE", "p50 ms", "p99 ms", "최대 지연 ms", "완료 대기 ms",
           "gap timeout", "건너뛴 유실 번호", "건너뛴 도착 번호", "유실 뒤 막힘", "막힘 지연 ms (3회 합, 최소 ~ 중앙 ~ 최대)"], rows)

    print("### drop 0 대비 증가 (3회 평균끼리)\n")
    rows = []
    for cfg, _ in CONFIGS:
        base = [data[("0", cfg, r)] for r in RUNS if ("0", cfg, r) in data]
        if not base:
            continue
        b_fp = statistics.mean(v["fp"] for v in base)
        b_mn = statistics.mean(v["missing_n"] for v in base)
        b_mr = statistics.mean(v["missing"] for v in base)
        for drop in DROPS[1:]:
            vs = [data[(drop, cfg, r)] for r in RUNS if (drop, cfg, r) in data]
            if not vs:
                continue
            fp = statistics.mean(v["fp"] for v in vs)
            mn = statistics.mean(v["missing_n"] for v in vs)
            mr = statistics.mean(v["missing"] for v in vs)
            rows.append([label[cfg], drop, agg([v["dropped"] for v in vs]), f"{b_fp:.1f} → {fp:.1f}", f"{fp - b_fp:+.1f}",
                         f"{b_mr:.1f}% → {mr:.1f}%", f"{mn - b_mn:+.1f}"])
    table(["구성", "drop", "유실", "오탐 (drop 0 → 이번)", "오탐 증가", "누락률 (drop 0 → 이번)", "누락 증가(약, 개)"], rows)

    print("### 유실 번호 확인 (v3)\n")
    rows = []
    for drop in DROPS[1:]:
        for cfg, _ in CONFIGS:
            if cfg.startswith("v2"):
                continue
            for r in RUNS:
                v = data.get((drop, cfg, r))
                if v:
                    rows.append([drop, label[cfg], f"r{r}", v["dropped"], v["lost_seq"],
                                 v["lost_not_skipped"] if cfg.startswith("v3s") else "–"])
    table(["drop", "구성", "회차", "시뮬레이터 유실", "chunk_log에 없는 번호", "그중 gap timeout이 건너뛰지 않은 번호"], rows)


if __name__ == "__main__":
    main()
