#!/usr/bin/env python3
"""v3 포화 처리량 4a("쌓아 두고 비우기") 분석. bench/saturation/sweep.sh 결과 → 마크다운 (표준 출력)

사용: python3 bench/saturation/analyze.py
입력: bench/saturation/raw/{v5000,v1000}/{모드}-{배치}/r{n}/
  meta.txt(쌓기·기동 시각), verify_result.txt(결과 행), stats.json, group.txt, status.txt, tags.txt, dlq_before/after.txt,
  docker.csv·java.csv·lag.csv(sample.py), stats_call_seconds.txt, logs/chunk_log.csv.gz(processed_by 포함)
비교: seed42-v100 = bench/dlq/raw/A/{v3a-na,v3h-20s}/base (dlq.md A의 base, x10 재생)
정의
- 처리 구간 = 첫 processed_at ~ 마지막 processed_at. 처리량 = chunk_log 행 수 / 처리 구간 길이
- 기동 = 첫 앱 프로세스 기동 직전 시각(2인스턴스는 a). 자원은 처리 구간 안 샘플만 쓴다
- java CPU% = ps 누적 CPU 시간 증가 / 벽시계 증가 × 100 (1초 간격, 100% = 코어 1개)
"""
import csv, gzip, json, os, re, statistics, sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "bench", "tail"))
from analyze import ts, ms  # noqa: E402

RAW = os.path.join(ROOT, os.environ.get("RAW", "bench/saturation/raw"))
DLQ_A = os.path.join(ROOT, "bench", "dlq", "raw", "A")
RUNS = tuple(os.environ.get("RUNS", "r1 r2 r3").split())   # 환경 변수 RUNS로 바꿀 수 있다 (예: RUNS="r2 r3 r4")
CONFIGS = [("v5000", m, p) for m in ("partition", "hybrid") for p in ("c3", "c6", "2x3")] + \
          [("v1000", m, "c3") for m in ("partition", "hybrid")]
PLACE = {"c3": "1인스턴스 c3", "c6": "1인스턴스 c6", "2x3": "2인스턴스 c3"}
MODE = {"partition": "partition", "hybrid": "hybrid 20s"}


def epoch(x):
    return datetime.fromtimestamp(float(x), tz=timezone.utc)


def result_row(path):
    for line in open(path):
        if line.startswith("| ") and not line.startswith("| 조건"):
            c = [x.strip() for x in line.strip().strip("|").split("|")]
            return {"missing": c[3], "fp": int(c[6]), "trip": c[9]}
    return None


def load(data, mode, place, run):
    d = os.path.join(RAW, data, f"{mode}-{place}", run)
    if not os.path.exists(os.path.join(d, "verify_result.txt")) or not os.path.exists(os.path.join(d, "logs", "chunk_log.csv.gz")):
        return None
    v = {"dir": d, "meta": {}}
    for i, line in enumerate(open(os.path.join(d, "meta.txt"))):
        if i == 0:   # 첫 줄: "data=… chunks=… mode=…"
            v["meta"].update(x.split("=", 1) for x in line.split())
        elif "=" in line:
            k, val = line.rstrip("\n").split("=", 1)
            v["meta"][k] = val
    v["result"] = result_row(os.path.join(d, "verify_result.txt"))
    m = re.search(r"processed (\d+)/(\d+) in (\d+)ms", open(os.path.join(d, "verify_result.txt")).read())
    v["await_ms"] = int(m.group(3)) if m else None
    rows = []
    with gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt") as f:
        for c in csv.DictReader(f):
            rows.append((ts(c["processed_at"]), c["processed_by"], int(c["kafka_partition"]), c["status"]))
    rows.sort(key=lambda r: r[0])
    v["n"] = len(rows)
    v["first"], v["last"] = rows[0][0], rows[-1][0]
    v["span"] = ms(v["last"] - v["first"]) / 1000
    v["bins"] = Counter(int(ms(r[0] - v["first"]) / 1000) // 10 for r in rows)
    v["by_inst"] = Counter(r[1] for r in rows)
    v["by_part"] = Counter(r[2] for r in rows)
    v["inst_part"] = defaultdict(set)
    for r in rows:
        v["inst_part"][r[1]].add(r[2])
    v["status"] = Counter(r[3] for r in rows)
    v["start"] = epoch(v["meta"]["app_start_a"])
    v["stats"] = json.load(open(os.path.join(d, "stats.json")))["data"]
    v["tags"] = Counter()
    for line in open(os.path.join(d, "tags.txt")):
        m = re.match(r"(\S+) (.+) (\d+)$", line.strip())
        if m:
            v["tags"][m.group(2)] += int(m.group(3))
    off = lambda f: sum(int(x.split(":")[2]) for x in open(os.path.join(d, f)) if x.count(":") == 2)
    v["dlq"] = off("dlq_after.txt") - off("dlq_before.txt")
    lags = [int(c[5]) for c in (l.split() for l in open(os.path.join(d, "group.txt")))
            if len(c) >= 6 and c[1] == "telemetry" and c[2].isdigit()]
    v["lag_end"] = sum(lags)
    lo, hi = v["first"].timestamp(), v["last"].timestamp()
    v["docker"] = defaultdict(lambda: {"cpu": [], "mem": []})
    with open(os.path.join(d, "docker.csv")) as f:
        for c in csv.DictReader(f):
            if lo <= float(c["t"]) <= hi and c["cpu_pct"]:
                v["docker"][c["name"]]["cpu"].append(float(c["cpu_pct"]))
                if c["mem_mib"]:
                    v["docker"][c["name"]]["mem"].append(float(c["mem_mib"]))
    v["java"] = defaultdict(lambda: {"cpu": [], "rss": []})
    with open(os.path.join(d, "java.csv")) as f:
        for c in csv.DictReader(f):
            t = float(c["t"])
            if lo <= t <= hi + 1 and c["cpu_pct"]:
                v["java"][c["label"]]["cpu"].append(float(c["cpu_pct"]))
            if c["rss_kib"]:
                v["java"][c["label"]]["rss"].append(int(c["rss_kib"]))
    v["lag"] = []
    with open(os.path.join(d, "lag.csv")) as f:
        for c in csv.DictReader(f):
            if c["lag_sum"]:
                v["lag"].append((float(c["t"]), int(c["lag_sum"])))
    p = os.path.join(d, "stats_call_seconds.txt")
    v["stats_call"] = [float(x) for x in open(p).read().split()] if os.path.exists(p) else []
    return v


def load_v100(cfg):
    d = os.path.join(DLQ_A, cfg, "base")
    sim = open(os.path.join(d, f"{cfg}-r1-sim.log")).read()
    m = re.search(r"\| reordered \+ c8[^|]*\|([^\n]*)", sim)
    c = [x.strip() for x in m.group(1).strip().strip("|").split("|")]
    stats = json.load(open(os.path.join(d, f"{cfg}-r1-stats.json")))["data"]
    status = Counter(r["status"] for r in csv.DictReader(open(os.path.join(d, f"{cfg}-chunk_log.csv"))))
    dlq = sum(1 for l in open(os.path.join(d, f"{cfg}-dlq_messages.txt")) if l.strip())
    return {"missing": c[2], "fp": int(c[5]), "trip": c[8], "late": status.get("LATE", 0), "n": sum(status.values()),
            "dedup": stats["duplicatesSkipped"], "dlq": dlq}


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(str(x).replace("|", "/") for x in r) + " |")
    print()


def avg_max(xs, fmt="{:.0f}"):
    return f"{fmt.format(statistics.mean(xs))} / {fmt.format(max(xs))}" if xs else "–"


def med_rng(xs, fmt="{:,.0f}"):
    xs = sorted(xs)
    if not xs:
        return "–"
    return f"{fmt.format(statistics.median(xs))} ({fmt.format(xs[0])}~{fmt.format(xs[-1])})"


def name(data, mode, place):
    return f"{data} {MODE[mode]} {PLACE[place]}"


def main():
    runs = {}
    for data, mode, place in CONFIGS:
        for r in RUNS:
            v = load(data, mode, place, r)
            if v:
                runs[(data, mode, place, r)] = v

    print("## 쌓기 (simulator --mode=replay --speed=Infinity, 앱 모두 꺼짐)\n")
    rows = []
    for (data, mode, place, r), v in runs.items():
        m = v["meta"]
        rl = m["replay_line"]
        g = lambda k: re.search(k + r"=([^,]+)", rl).group(1)
        rows.append([name(data, mode, place), r, m["chunks"], g("sent"), g("failed"), g("reordered"), f"{int(g('elapsed').rstrip('ms')):,}",
                     f"{(float(m['replay_end']) - float(m['replay_start'])):.1f}", m["offsets_added"],
                     "같다" if m["offsets_added"] == m["chunks"] else "다르다", m["lag_before"]])
    table(["구성", "회차", "묶음 수", "sent", "failed", "역순 도착", "replay elapsed ms", "쌓기 벽시계 s (JVM 기동 포함)",
           "끝 오프셋 합 증가", "= 묶음 수", "쌓기 전 LAG 합"], rows)

    print("## 비우기: 회차별\n")
    rows = []
    for (data, mode, place, r), v in runs.items():
        rows.append([name(data, mode, place), r, f"{v['n']:,}", f"{v['span']:.1f}", f"{v['n'] / v['span']:,.0f}",
                     f"{ms(v['first'] - v['start']) / 1000:.2f}", f"{ms(v['last'] - v['start']) / 1000:.1f}",
                     f"{v['await_ms'] / 1000:.1f}" if v["await_ms"] is not None else "–",
                     ", ".join(f"{k} {n:,}" for k, n in sorted(v["by_inst"].items())),
                     avg_max(v["docker"]["fms-postgres"]["cpu"]), avg_max(v["docker"]["fms-kafka"]["cpu"]),
                     "; ".join(f"{k} {avg_max(x['cpu'])}" for k, x in sorted(v["java"].items())),
                     "; ".join(f"{k} {max(x['rss']) / 1024:,.0f}" for k, x in sorted(v["java"].items()) if x["rss"]),
                     f"{max(v['docker']['fms-postgres']['mem'] or [0]):,.0f} / {max(v['docker']['fms-kafka']['mem'] or [0]):,.0f}",
                     v["lag_end"]])
    table(["구성", "회차", "처리 묶음", "처리 구간 s", "처리량 묶음/s", "기동 → 첫 처리 s", "기동 → 마지막 처리 s",
           "verify 대기 s", "인스턴스별 묶음", "postgres CPU% 평균 / 최대", "kafka CPU% 평균 / 최대",
           "java CPU% 평균 / 최대", "java RSS 최대 MiB", "메모리 최대 MiB (postgres / kafka)", "끝 LAG 합"], rows)

    print("## 비우기: 구성별 (3회 중앙값 (최소~최대))\n")
    rows = []
    for data, mode, place in CONFIGS:
        vs = [runs[(data, mode, place, r)] for r in RUNS if (data, mode, place, r) in runs]
        if not vs:
            continue
        rows.append([name(data, mode, place), len(vs), med_rng([v["n"] / v["span"] for v in vs]),
                     med_rng([v["span"] for v in vs], "{:.1f}"), med_rng([ms(v["first"] - v["start"]) / 1000 for v in vs], "{:.2f}"),
                     med_rng([ms(v["last"] - v["start"]) / 1000 for v in vs], "{:.1f}"),
                     med_rng([statistics.mean(v["docker"]["fms-postgres"]["cpu"]) for v in vs if v["docker"]["fms-postgres"]["cpu"]]),
                     med_rng([statistics.mean(v["docker"]["fms-kafka"]["cpu"]) for v in vs if v["docker"]["fms-kafka"]["cpu"]]),
                     med_rng([sum(statistics.mean(x["cpu"]) for x in v["java"].values() if x["cpu"]) for v in vs])])
    table(["구성", "회차 수", "처리량 묶음/s", "처리 구간 s", "기동 → 첫 처리 s", "기동 → 마지막 처리 s",
           "postgres CPU% 평균", "kafka CPU% 평균", "java CPU% 평균 (인스턴스 합)"], rows)

    print("## 10초 구간별 처리 묶음 수 (첫 처리 기준, 구간 시작 초)\n")
    rows = []
    for (data, mode, place, r), v in runs.items():
        rows.append([name(data, mode, place), r, ", ".join(f"{k * 10}s {v['bins'][k]:,}" for k in range(0, max(v["bins"]) + 1))])
    table(["구성", "회차", "구간별 묶음 수"], rows)

    print("## 인스턴스·파티션별 처리 묶음 수\n")
    rows = []
    for (data, mode, place, r), v in runs.items():
        rows.append([name(data, mode, place), r,
                     "; ".join(f"{k}: 파티션 {','.join(map(str, sorted(p)))}" for k, p in sorted(v["inst_part"].items())),
                     ", ".join(f"p{k} {n:,}" for k, n in sorted(v["by_part"].items()))])
    table(["구성", "회차", "인스턴스가 처리한 파티션", "파티션별 묶음"], rows)

    print("## 정확도·LATE·[dedup]·DLQ (seed42-v100 base와 나란히, 경향만)\n")
    rows = []
    for cfg, mode in (("v3a-na", "partition"), ("v3h-20s", "hybrid")):
        b = load_v100(cfg)
        rows.append([f"v100 {MODE[mode]} (dlq.md A base, x10 재생)", "-", f"{b['n']:,}", f"{b['missing']} / {b['fp']} / {b['trip']}",
                     b["late"], b["dedup"], "–", b["dlq"], "–", "–", "–"])
    for (data, mode, place, r), v in runs.items():
        res = v["result"]
        rows.append([name(data, mode, place), r, f"{v['n']:,}", f"{res['missing']} / {res['fp']} / {res['trip']}",
                     v["status"].get("LATE", 0), v["stats"]["duplicatesSkipped"], v["tags"]["[dedup]"], v["dlq"],
                     v["tags"]["[reorder] gap timeout"], v["tags"]["[reorder] gap watermark"], v["tags"]["[reorder] stall"]])
    table(["구성", "회차", "chunk_log", "누락률 / 오탐 / 트립", "LATE", "duplicatesSkipped (stats)", "[dedup] 줄", "DLQ 메시지",
           "gap timeout 줄", "gap watermark 줄", "[reorder] stall 줄"], rows)

    print("## 기타\n")
    rows = []
    for (data, mode, place, r), v in runs.items():
        st = dict(v["status"])
        rows.append([name(data, mode, place), r, st, v["tags"]["[infra]"], v["tags"]["[retry]"], v["tags"]["[conflict]"],
                     ", ".join(f"{x:.3f}" for x in v["stats_call"]) or "–",
                     f"{max(l for _, l in v['lag']):,}" if v["lag"] else "–"])
    table(["구성", "회차", "상태", "[infra]", "[retry]", "[conflict]", "/admin/stats 응답 s (처리 뒤 5회)", "샘플 LAG 합 최대"], rows)


if __name__ == "__main__":
    main()
