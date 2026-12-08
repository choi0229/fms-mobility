#!/usr/bin/env python3
"""bench/cpu/raw/*.csv → cpu.md에 붙일 표 (마크다운, 표준 출력) + raw/summary-runs.csv (회차별 값)

사용: python3 bench/cpu/summarize.py

단위
- CPU는 모두 "코어" (1.0 = 코어 1개를 꽉 쓴 상태)
    앱:     process_cpu_usage × NCPU   (process_cpu_usage는 호스트 전체 코어 대비 0~1, NCPU = hw.ncpu = 10)
    docker: cpu_pct ÷ 100              (docker stats는 100% = 코어 1개)
- CPU 시간(코어·초) = 구간 안 1초 표본의 합
- Heap: sum(jvm_memory_used_bytes{area="heap"}), MiB

- 구간 [start, end)에 든 1초 표본만 쓴다.
- 3회 표의 값 = 평균. 회차 간 (최대−최소)가 평균의 25%를 넘고 절대 차이도 기준 이상이면 (최소~최대)를 붙인다.
"""
import csv, glob, os, re, statistics
from collections import defaultdict

NCPU = 10  # sysctl -n hw.ncpu (측정 호스트). Docker Desktop VM도 10 CPU
RAW = os.path.join(os.path.dirname(os.path.abspath(__file__)), "raw")
CONFIGS = [("v2", "v2"), ("v3a", "v3-A"), ("v3b", "v3-B 10s")]
PHASES = [("idle_before", "유휴 전"), ("process", "처리"), ("idle_after", "유휴 후")]
EXPECTED = {"v2": (9, "96.0%"), "v3a": (41, "87.0%"), "v3b": (8, "96.5%")}

# (키, 제목, 소수 자리, 범위 표시 최소 절대 차이)
PHASE_METRICS = [
    ("app_avg", "앱 평균", 3, 0.01), ("app_max", "앱 최대", 2, 0.05),
    ("pg_avg", "postgres 평균", 3, 0.01), ("pg_max", "postgres 최대", 2, 0.05),
    ("kafka_avg", "kafka 평균", 3, 0.01), ("kafka_max", "kafka 최대", 2, 0.05),
]
HEAP_METRICS = [("heap_avg", "Heap 평균", 0, 10), ("heap_max", "Heap 최대", 0, 10)]
CPU_TIME = [("app_cs", "앱"), ("pg_cs", "postgres"), ("kafka_cs", "kafka")]


def read(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def run_stats(prefix):
    app = read(prefix + "-app.csv")
    docker = read(prefix + "-docker.csv")
    out = {}
    for ph in read(prefix + "-phases.csv"):
        s, e = int(ph["start_epoch"]), int(ph["end_epoch"])
        a = [r for r in app if s <= int(r["epoch"]) < e and r["cpu"] and r["heap_bytes"]]
        app_cores = [float(r["cpu"]) * NCPU for r in a]
        heap = [float(r["heap_bytes"]) / 1048576 for r in a]
        d = defaultdict(list)
        for r in docker:
            if s <= int(r["epoch"]) < e:
                d[r["container"]].append(float(r["cpu_pct"]) / 100)
        pg, kafka = d["fms-postgres"], d["fms-kafka"]
        out[ph["phase"]] = {
            "app_avg": statistics.mean(app_cores), "app_max": max(app_cores), "app_cs": sum(app_cores),
            "pg_avg": statistics.mean(pg), "pg_max": max(pg), "pg_cs": sum(pg),
            "kafka_avg": statistics.mean(kafka), "kafka_max": max(kafka), "kafka_cs": sum(kafka),
            "heap_avg": statistics.mean(heap), "heap_max": max(heap),
            "duration_s": e - s, "app_n": len(a), "pg_n": len(pg), "kafka_n": len(kafka),
        }
    return out


def sim_result(prefix):
    """시뮬레이터 결과 행 → (오탐, 트립 일치율, 행 원문)"""
    with open(prefix + "-sim.log") as f:
        rows = [re.sub(r"^.*?\] [^|]*", "", l).strip() for l in f if "| reordered + c8" in l]
    if not rows:
        return None, None, "(결과 행 없음)"
    cols = [c.strip() for c in rows[-1].strip("|").split("|")]
    # | 조건 | 역순 도착 | 전송 실패 | 누락률 | 중복률 | 순서 오류율 | 오탐 | Precision | Recall | 트립 완전 일치율 |
    return int(cols[6]), cols[9], rows[-1]


def fmt(v, digits):
    return f"{v:,.{digits}f}"


def cell(values, digits, min_abs):
    m, lo, hi = statistics.mean(values), min(values), max(values)
    if len(values) > 1 and hi - lo >= min_abs and (m == 0 or (hi - lo) / m > 0.25):
        return f"{fmt(m, digits)} ({fmt(lo, digits)}~{fmt(hi, digits)})"
    return fmt(m, digits)


def table(header, rows):
    print("| " + " | ".join(header) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(r) + " |")
    print()


def main():
    runs = defaultdict(dict)
    sims = defaultdict(dict)
    for path in sorted(glob.glob(os.path.join(RAW, "*-phases.csv"))):
        prefix = path[: -len("-phases.csv")]
        cfg, run = re.match(r"(.+)-r(\d+)$", os.path.basename(prefix)).groups()
        if not os.path.exists(prefix + "-app.csv"):
            continue  # 진행 중인 회차
        runs[cfg][int(run)] = run_stats(prefix)
        sims[cfg][int(run)] = sim_result(prefix)
    configs = [(c, l) for c, l in CONFIGS if runs[c]]

    keys = ["duration_s", "app_n", "pg_n", "kafka_n", "app_avg", "app_max", "app_cs", "pg_avg", "pg_max", "pg_cs",
            "kafka_avg", "kafka_max", "kafka_cs", "heap_avg", "heap_max"]
    with open(os.path.join(RAW, "summary-runs.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["config", "run", "phase", *keys])
        for cfg, _ in configs:
            for run, st in sorted(runs[cfg].items()):
                for ph, _ in PHASES:
                    w.writerow([cfg, run, ph, *(f"{st[ph][k]:.4f}" for k in keys)])

    print("### CPU (코어, 3회 평균)\n")
    table(["구성", "구간"] + [t for _, t, _, _ in PHASE_METRICS],
          [[label, ph_label] + [cell([st[ph][k] for st in runs[cfg].values()], d, a) for k, _, d, a in PHASE_METRICS]
           for cfg, label in configs for ph, ph_label in PHASES])

    print("### Heap (MiB, 3회 평균)\n")
    table(["구성", "구간"] + [t for _, t, _, _ in HEAP_METRICS],
          [[label, ph_label] + [cell([st[ph][k] for st in runs[cfg].values()], d, a) for k, _, d, a in HEAP_METRICS]
           for cfg, label in configs for ph, ph_label in PHASES])

    print("### 처리 구간 CPU 시간 (코어·초)\n")
    rows = []
    for cfg, label in configs:
        for run, st in sorted(runs[cfg].items()):
            p = st["process"]
            rows.append([label, f"r{run}", str(p["duration_s"])] + [fmt(p[k], 1) for k, _ in CPU_TIME])
        vals = list(runs[cfg].values())
        rows.append([f"**{label}**", "**3회 평균 (최소~최대)**", fmt(statistics.mean(v["process"]["duration_s"] for v in vals), 0)]
                    + [f"{fmt(statistics.mean(x), 1)} ({fmt(min(x), 1)}~{fmt(max(x), 1)})"
                       for x in ([v["process"][k] for v in vals] for k, _ in CPU_TIME)])
    table(["구성", "회차", "구간 s"] + [t for _, t in CPU_TIME], rows)

    print("### 시뮬레이터 결과 확인\n")
    rows = []
    for cfg, label in configs:
        exp_fp, exp_trip = EXPECTED[cfg]
        for run, (fp, trip, _) in sorted(sims[cfg].items()):
            same = fp == exp_fp and trip == exp_trip
            rows.append([label, f"r{run}", f"{exp_fp} / {exp_trip}", f"{fp} / {trip}", "같음" if same else "**다름**"])
    table(["구성", "회차", "기대 (오탐 / 트립)", "실제", "일치"], rows)

    print("### 표본 수 (회차별 최소~최대)\n")
    rows = []
    for cfg, label in configs:
        for ph, ph_label in PHASES:
            rows.append([label, ph_label] + [f"{min(v[ph][k] for v in runs[cfg].values())}~{max(v[ph][k] for v in runs[cfg].values())}"
                                             for k in ("duration_s", "app_n", "pg_n", "kafka_n")])
    table(["구성", "구간", "구간 s", "앱 표본", "postgres 표본", "kafka 표본"], rows)

    print("### 시뮬레이터 결과 행 원문\n")
    for cfg, label in configs:
        for run, (_, _, row) in sorted(sims[cfg].items()):
            print(f"- {label} r{run}: `{row}`")


if __name__ == "__main__":
    main()
