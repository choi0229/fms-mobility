#!/usr/bin/env python3
"""
v3 지속 부하 4b 분석. python3 bench/sustained/analyze.py > bench/results/sustained.md 용 표 (관찰 절은 손으로)

입력: bench/sustained/raw/{c3|c6}/x{배속}/{회차}/  (bench/sustained/run.sh 결과)
정의:
- 목표 유입 묶음/s = 161,894 / 822s(seed42-v5000 sentAt 범위) × 배속
- 실제 송신 묶음/s = chunk_log 행 수 / (produced_at 최대 − 최소). produced_at = Kafka 레코드 CreateTime(시뮬레이터 송신 시각)
  재생 시작·끝 = produced_at 최소·최대 (experiment 모드는 [replay] 줄을 찍지 않는다)
- 묶음 지연 = processed_at − produced_at (모든 status). 10초 구간은 produced_at 기준(재생 시작부터)
- LAG = sample.py lag.csv (5초, 컨슈머 그룹 v3-event telemetry LAG 합). 후반 기울기 = 재생 구간 뒤쪽 절반의 표본에 맞춘 직선 기울기(묶음/s).
  재생 끝 LAG = 재생 끝 앞뒤 표본의 선형 보간
- 비우는 시간 = 마지막 processed_at − 재생 끝
- 처리량 10초 구간 = processed_at 기준(재생 시작부터) 10초마다 처리 묶음 수 / 10
- CPU = 첫 processed_at ~ 마지막 processed_at 사이 표본 평균/최대 (docker stats, java ps)
- seq 표본당 최대 = 같은 구간 pg_tables.csv 5초 표본 사이 chunk_log seq_scan 증가의 최댓값 (/admin/stats 1회 = 6)
"""
import bisect, csv, gzip, os, re, statistics, sys
from collections import Counter, defaultdict
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAW = os.path.join(ROOT, os.environ.get("RAW", "bench/sustained/raw"))
RATE1 = 161894 / 822.0
REF_4A = {"c3": 1633, "c6": 1996}   # 4a Y 비우기 처리량 중앙값 (hybrid 20s, saturation.md)


def pts(s):
    s = s.strip()
    if s.endswith("+00"):
        s = s[:-3]
    if "." in s:
        h, f = s.split(".")
        s = h + "." + f.ljust(6, "0")[:6]
    return datetime.fromisoformat(s + "+00:00").timestamp()


def pct(xs, q):
    if not xs:
        return float("nan")
    k = (len(xs) - 1) * q
    i = int(k)
    return xs[i] if i + 1 >= len(xs) else xs[i] + (xs[i + 1] - xs[i]) * (k - i)


def meta(d):
    m = {}
    for i, l in enumerate(open(os.path.join(d, "meta.txt"))):
        if i == 0:
            m.update(x.split("=", 1) for x in l.split())
        elif "=" in l:
            k, v = l.rstrip("\n").split("=", 1)
            m[k] = v
    return m


def stats_file(path):
    out = {}
    if not os.path.exists(path):
        return out
    lines = open(path).read().splitlines()
    hdr = lines[1].split("|")
    for l in lines[2:]:
        c = l.split("|")
        out[c[0]] = dict(zip(hdr, c))
    return out


def result_row(d):
    for l in open(os.path.join(d, "verify_result.txt")):
        if l.startswith("| reordered"):
            c = [x.strip() for x in l.strip().strip("|").split("|")]
            return {"reordered": c[1], "failed": c[2], "missing": c[3], "dup": c[4], "order": c[5], "fp": c[6], "p": c[7], "r": c[8], "trip": c[9]}
    return None


def load(place, speed, run):
    d = os.path.join(RAW, place, f"x{speed}", run)
    if not os.path.exists(os.path.join(d, "logs", "chunk_log.csv.gz")) or not os.path.exists(os.path.join(d, "verify_result.txt")):
        return None
    v = {"dir": d, "place": place, "speed": speed, "run": run, "m": meta(d)}
    rows = []
    with gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt") as f:
        for c in csv.DictReader(f):
            rows.append((pts(c["produced_at"]), pts(c["processed_at"]), c["status"]))
    v["n"] = len(rows)
    p0, p1 = min(r[0] for r in rows), max(r[0] for r in rows)
    q0, q1 = min(r[1] for r in rows), max(r[1] for r in rows)
    v.update(p0=p0, p1=p1, q0=q0, q1=q1)
    v["send_rate"] = len(rows) / (p1 - p0)
    v["target"] = RATE1 * float(speed)
    lat = sorted(r[1] - r[0] for r in rows)
    v["lat"] = {q: pct(lat, q) for q in (0.5, 0.9, 0.99)}
    v["lat_max"] = lat[-1]
    latp = sorted(r[1] - r[0] for r in rows if r[2] == "PROCESSED")
    v["latp"] = {q: pct(latp, q) for q in (0.5, 0.99)}
    by = defaultdict(list)
    for r in rows:
        by[int((r[0] - p0) // 10)].append(r[1] - r[0])
    v["lat_bins"] = [(k, pct(sorted(by[k]), 0.5), pct(sorted(by[k]), 0.99), len(by[k])) for k in sorted(by)]
    thr = Counter(int((r[1] - p0) // 10) for r in rows)
    v["thr_bins"] = [(k, thr[k] / 10) for k in range(0, max(thr) + 1)]
    v["status"] = Counter(r[2] for r in rows)

    # 데이터 모양과 무관한 10초 구간: 유입(produced_at)·처리(processed_at)·미처리(그 시점까지 produced − processed)·그 구간 produced 묶음 지연
    prod = sorted(r[0] for r in rows); proc = sorted(r[1] for r in rows)
    v["prod_sorted"], v["proc_sorted"] = prod, proc
    backlog = lambda t: bisect.bisect_right(prod, t) - bisect.bisect_right(proc, t)
    v["backlog"] = backlog
    nb = int((q1 - p0) // 10) + 1
    pin = Counter(int((r[0] - p0) // 10) for r in rows)
    pout = Counter(int((r[1] - p0) // 10) for r in rows)
    bins = []
    for k in range(nb):
        a, b = p0 + 10 * k, p0 + 10 * (k + 1)
        ls = sorted(by.get(k, []))
        bins.append({"k": k, "in": pin[k] / 10, "out": pout[k] / 10, "bl0": backlog(a), "bl1": backlog(b),
                     "p50": pct(ls, 0.5) if ls else None, "p99": pct(ls, 0.99) if ls else None, "in_replay": a < p1})
    v["bins"] = bins

    # LAG
    lag = [(float(x["t"]), int(x["lag_sum"])) for x in csv.DictReader(open(os.path.join(d, "lag.csv"))) if x["lag_sum"]]
    v["lag_max"] = max(l for _, l in lag) if lag else None
    mid = (p0 + p1) / 2
    half = [(t, l) for t, l in lag if mid <= t <= p1]
    if len(half) >= 2:
        mt = statistics.fmean(t for t, _ in half); ml = statistics.fmean(l for _, l in half)
        den = sum((t - mt) ** 2 for t, _ in half)
        v["lag_slope"] = sum((t - mt) * (l - ml) for t, l in half) / den if den else float("nan")
    else:
        v["lag_slope"] = float("nan")
    v["lag_half_n"] = len(half)
    v["lag_end"] = None
    for (ta, la), (tb, lb) in zip(lag, lag[1:]):
        if ta <= p1 <= tb:
            v["lag_end"] = la + (lb - la) * (p1 - ta) / (tb - ta) if tb > ta else la
    v["lag_series"] = [(t - p0, l) for t, l in lag if p0 - 5 <= t <= q1 + 5]
    v["drain"] = q1 - p1

    # CPU
    dk = defaultdict(list)
    for x in csv.DictReader(open(os.path.join(d, "docker.csv"))):
        if q0 <= float(x["t"]) <= q1 and x["cpu_pct"]:
            dk[x["name"]].append(float(x["cpu_pct"]))
    jv = [float(x["cpu_pct"]) for x in csv.DictReader(open(os.path.join(d, "java.csv"))) if x["cpu_pct"] and q0 <= float(x["t"]) <= q1]
    v["cpu"] = {"pg": dk.get("fms-postgres", []), "kafka": dk.get("fms-kafka", []), "java": jv}
    waits = Counter(); nsamp = set()
    for x in csv.DictReader(open(os.path.join(d, "pg_activity.csv"))):
        t = float(x["t"])
        if q0 <= t <= q1:
            nsamp.add(t)
            if x["state"] == "active":
                waits[(x["wait_event_type"] + ":" + x["wait_event"]) if x["wait_event_type"] else "CPU(no wait)"] += int(x["count"])
    v["waits"] = waits; v["wait_samples"] = len(nsamp)

    # seq_scan 표본당 최대, autoanalyze, reltuples
    pg = [x for x in csv.DictReader(open(os.path.join(d, "pg_tables.csv"))) if x["relname"] == "chunk_log"]
    win = [x for x in pg if q0 - 5 <= float(x["t"]) <= q1 + 5]
    v["seq_max"] = max((int(b["seq_scan"]) - int(a["seq_scan"]) for a, b in zip(win, win[1:])), default=None)
    v["seq_sum"] = int(win[-1]["seq_scan"]) - int(win[0]["seq_scan"]) if win else None
    v["idx_sum"] = int(win[-1]["idx_scan"]) - int(win[0]["idx_scan"]) if win else None
    aa = []
    for a, b in zip(pg, pg[1:]):
        if int(b["autoanalyze_count"]) > int(a["autoanalyze_count"]):
            aa.append((pts(b["last_autoanalyze"]) - p0, b.get("reltuples", "")))
    v["aa"] = aa
    v["pre"] = stats_file(os.path.join(d, "pre_start_stats.txt"))
    v["post_reset"] = stats_file(os.path.join(d, "post_reset_stats.txt"))
    m = v["m"]
    v["restored_at"] = float(m["stats_restored"]) - p0 if m.get("stats_restored") else None

    # 정확도·태그·DLQ
    v["res"] = result_row(d)
    v["tags"] = {}
    for l in open(os.path.join(d, "tags.txt")):
        mm = re.match(r"app-a (.+) (\d+)$", l.strip())
        if mm:
            v["tags"][mm.group(1)] = int(mm.group(2))
    off = lambda f: sum(int(l.rsplit(":", 1)[1]) for l in open(os.path.join(d, f)) if l.count(":") == 2)
    v["dlq"] = off("dlq_after.txt") - off("dlq_before.txt")
    return v


def am(xs, fmt="{:.0f}"):
    return f"{fmt.format(statistics.fmean(xs))} / {fmt.format(max(xs))}" if xs else "–"


def table(h, rows):
    print("| " + " | ".join(h) + " |")
    print("|" + "---|" * len(h))
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")
    print()


def main():
    runs = []
    for place in ("c3", "c6"):
        pdir = os.path.join(RAW, place)
        if not os.path.isdir(pdir):
            continue
        for sp in sorted(os.listdir(pdir), key=lambda s: float(s[1:])):
            for r in sorted(os.listdir(os.path.join(pdir, sp))):
                v = load(place, sp[1:], r)
                if v:
                    runs.append(v)

    print("## 배속별 요약\n")
    rows = []
    for v in runs:
        rows.append([v["place"], f"x{v['speed']}", v["run"], f"{v['target']:,.0f}", f"{v['send_rate']:,.0f}",
                     f"{REF_4A[v['place']]:,}",
                     f"{max(b for _, b in v['thr_bins']):,.0f}",
                     f"{v['lat'][0.5]:.2f} / {v['lat'][0.99]:.2f} / {v['lat_max']:.2f}",
                     f"{v['lag_max']:,}", f"{v['lag_slope']:,.1f}", f"{v['lag_end']:,.0f}" if v["lag_end"] is not None else "–",
                     f"{v['drain']:.1f}", v["status"].get("LATE", 0), v["res"]["missing"] + " / " + v["res"]["fp"] + " / " + v["res"]["trip"]])
    table(["배치", "배속", "회차", "목표 유입 묶음/s", "실제 송신 묶음/s", "참고: 4a Y 비우기 처리량", "처리량 10초 구간 최대 묶음/s",
           "지연 p50 / p99 / 최대 s", "LAG 최대", "LAG 후반 기울기 묶음/s", "재생 끝 LAG", "재생 끝 → 마지막 처리 s", "LATE", "누락 / 오탐 / 트립"], rows)

    print("## 실행별: 송신·지연·LAG\n")
    rows = []
    for v in runs:
        rows.append([v["place"], f"x{v['speed']}", v["run"], f"{v['n']:,}", f"{v['p1'] - v['p0']:.1f}", f"{v['send_rate']:,.0f} ({v['send_rate'] / v['target'] * 100:.1f}%)",
                     f"{v['lat'][0.5]:.2f} / {v['lat'][0.9]:.2f} / {v['lat'][0.99]:.2f} / {v['lat_max']:.2f}",
                     f"{v['latp'][0.5]:.2f} / {v['latp'][0.99]:.2f}",
                     f"{v['lag_max']:,}", f"{v['lag_slope']:,.1f} ({v['lag_half_n']}표본)", f"{v['lag_end']:,.0f}" if v["lag_end"] is not None else "–",
                     f"{v['drain']:.1f}", f"{v['q0'] - v['p0']:.2f}"])
    table(["배치", "배속", "회차", "묶음", "재생 구간 s", "실제 송신 묶음/s (목표 대비)", "지연 p50 / p90 / p99 / 최대 s (전체)", "지연 p50 / p99 s (PROCESSED만)",
           "LAG 최대", "LAG 후반 기울기 묶음/s", "재생 끝 LAG", "재생 끝 → 마지막 처리 s", "재생 시작 → 첫 처리 s"], rows)

    print("## 10초 구간별 묶음 지연 p50 / p99 s (produced_at 기준, 재생 시작부터)\n")
    rows = []
    for v in runs:
        rows.append([v["place"], f"x{v['speed']}", v["run"], ", ".join(f"{k * 10}s {a:.1f}/{b:.1f}" for k, a, b, _ in v["lat_bins"])])
    table(["배치", "배속", "회차", "구간 시작 p50/p99"], rows)

    print("## 10초 구간별 처리량 묶음/s (processed_at 기준, 재생 시작부터)\n")
    rows = []
    for v in runs:
        rows.append([v["place"], f"x{v['speed']}", v["run"], ", ".join(f"{k * 10}s {b:,.0f}" for k, b in v["thr_bins"])])
    table(["배치", "배속", "회차", "구간 시작 묶음/s"], rows)

    print("## LAG 합 5초 표본 (재생 시작 기준 초: LAG)\n")
    rows = []
    for v in runs:
        rows.append([v["place"], f"x{v['speed']}", v["run"], ", ".join(f"{t:.0f}s {l:,}" for t, l in v["lag_series"])])
    table(["배치", "배속", "회차", "표본"], rows)

    print("## 자원·pg 대기\n")
    rows = []
    for v in runs:
        tot = sum(v["waits"].values())
        rows.append([v["place"], f"x{v['speed']}", v["run"], am(v["cpu"]["pg"]), am(v["cpu"]["kafka"]), am(v["cpu"]["java"]),
                     ", ".join(f"{k} {n}" for k, n in v["waits"].most_common(3)) + f" (표본 {v['wait_samples']}, active 합 {tot})"])
    table(["배치", "배속", "회차", "postgres CPU% 평균 / 최대", "kafka CPU% 평균 / 최대", "java CPU% 평균 / 최대", "pg active 대기 상위 (5초 표본 합)"], rows)

    print("## 정확도·LATE·포기·기타\n")
    rows = []
    for v in runs:
        t = v["tags"]; r = v["res"]
        rows.append([v["place"], f"x{v['speed']}", v["run"], r["reordered"], r["failed"], f"{r['missing']} / {r['dup']} / {r['order']}", f"{r['fp']} / {r['p']} / {r['r']} / {r['trip']}",
                     dict(v["status"]), t.get("[reorder] gap timeout"), t.get("[reorder] gap watermark"),
                     " ".join(f"{k[1:-1]} {t.get(k)}" for k in ("[dedup]", "[infra]", "[retry]", "[conflict]")), t.get("[reorder] stall"), v["dlq"],
                     v["m"].get("lag_after", "–")])
    table(["배치", "배속", "회차", "역순 도착", "전송 실패", "누락 / 중복 / 순서 오류", "오탐 / P / R / 트립", "chunk_log status", "gap timeout 줄", "gap watermark 줄",
           "dedup·infra·retry·conflict 줄", "stall 줄", "DLQ 메시지", "끝 LAG 합"], rows)

    print("## 통계 고정 확인\n")
    rows = []
    for v in runs:
        pre = v["pre"]; post = v["post_reset"]; m = v["m"]
        rt = lambda s: " / ".join(s.get(k, {}).get("reltuples", "?") for k in ("chunk_log", "vehicle_state", "trip_event", "vehicle_hold"))
        rows.append([v["place"], f"x{v['speed']}", v["run"], rt(pre), rt(post) if post else "–",
                     f"{v['restored_at']:.1f}s / {m.get('stats_restored_n_live', '–')} ({m.get('stats_restored_by', '–')})" if v["restored_at"] is not None else "–",
                     f"{v['seq_sum']:,} / {v['idx_sum']:,}", v["seq_max"],
                     ", ".join(f"{t:.1f}s (reltuples {rt_})" for t, rt_ in v["aa"]) or "없음"])
    table(["배치", "배속", "회차", "기동 직전 reltuples (chunk_log / vehicle_state / trip_event / vehicle_hold)", "reset 직후 reltuples",
           "autovacuum 되돌림 (재생 시작 기준) / 그때 n_live", "chunk_log seq + / idx + (처리 구간)", "seq 5초 표본당 최대",
           "chunk_log autoanalyze (재생 시작 기준, 그 뒤 첫 표본 reltuples)"], rows)
    extra(runs)


def extra(runs):
    print("## 1a. 10초 구간별 유입·처리·미처리·지연 (재생 시작 = produced_at 최소 기준)\n")
    print("미처리 = 구간 끝 시각까지 produced된 묶음 수 − processed된 묶음 수 (chunk_log). 지연 = 그 구간에 produced된 묶음의 processed_at − produced_at.\n")
    for v in runs:
        print(f"### {v['place']} x{v['speed']} {v['run']}\n")
        rows = []
        for b in v["bins"]:
            rows.append([f"{b['k'] * 10}s", f"{b['in']:,.0f}", f"{b['out']:,.0f}", f"{b['bl1']:,}", f"{b['bl1'] - b['bl0']:+,}",
                         f"{b['p50']:.2f}" if b["p50"] is not None else "–", f"{b['p99']:.2f}" if b["p99"] is not None else "–"])
        table(["구간", "유입 묶음/s", "처리 묶음/s", "미처리 (구간 끝)", "미처리 증감", "지연 p50 s", "지연 p99 s"], rows)

    print("## 1b. 유입 묶음/s 구간별 (재생 구간 안 10초 구간, 모든 실행)\n")
    print("재생 구간 안 = 구간 시작이 produced_at 최대보다 앞. 지연 p50/p99는 10초 구간 값들의 중앙값. 미처리 늘어남 = 구간 끝 미처리 > 구간 시작 미처리.\n")
    W = 250
    for place in ("c3", "c6"):
        g = defaultdict(list)
        for v in runs:
            if v["place"] != place:
                continue
            for b in v["bins"]:
                if b["in_replay"] and b["p50"] is not None:
                    g[int(b["in"] // W)].append(b)
        if not g:
            continue
        print(f"### {place}\n")
        rows = []
        for k in sorted(g):
            bs = g[k]
            rows.append([f"{k * W:,}~{(k + 1) * W:,}", len(bs), f"{statistics.median(b['p50'] for b in bs):.2f}", f"{statistics.median(b['p99'] for b in bs):.2f}",
                         f"{max(b['p99'] for b in bs):.2f}",
                         f"{sum(1 for b in bs if b['bl1'] > b['bl0'])}/{len(bs)} ({sum(1 for b in bs if b['bl1'] > b['bl0']) / len(bs) * 100:.0f}%)",
                         f"{statistics.median(b['out'] for b in bs):,.0f}"])
        table(["유입 묶음/s", "10초 구간 수", "지연 p50 중앙값 s", "지연 p99 중앙값 s", "지연 p99 최대 s", "미처리 늘어난 구간", "처리 묶음/s 중앙값"], rows)

    print("## 1c. 처리 묶음/s: 10초 구간 최댓값과, 미처리가 늘고 있던 구간의 중앙값\n")
    rows = []
    for v in runs:
        up = [b["out"] for b in v["bins"] if b["bl1"] > b["bl0"] and b["in_replay"]]
        rows.append([v["place"], f"x{v['speed']}", v["run"], f"{max(b['out'] for b in v['bins']):,.0f}",
                     f"{statistics.median(up):,.0f}" if up else "–", len(up)])
    table(["배치", "배속", "회차", "처리 묶음/s 10초 구간 최대", "미처리 늘던 구간 처리 묶음/s 중앙값", "미처리 늘던 구간 수"], rows)

    print("## 2. Kafka LAG 합(5초 표본)과 미처리 묶음 (같은 시각, c3 x2·x8·x12)\n")
    print("미처리 = 표본 시각까지 produced − processed (chunk_log). 차이 = LAG − 미처리.\n")
    for v in runs:
        if v["place"] != "c3" or v["speed"] not in ("2", "8", "12") or v["run"] != "r1":
            continue
        print(f"### c3 x{v['speed']} {v['run']}\n")
        lag = [(float(x["t"]), int(x["lag_sum"])) for x in csv.DictReader(open(os.path.join(v["dir"], "lag.csv"))) if x["lag_sum"]]
        rows = []
        diffs = []
        for t, l in lag:
            if v["p0"] - 5 <= t <= v["q1"] + 10:
                bl = v["backlog"](t)
                rows.append([f"{t - v['p0']:.0f}s", f"{l:,}", f"{bl:,}", f"{l - bl:+,}"])
                diffs.append(l - bl)
        table(["재생 시작 기준", "LAG 합", "미처리", "차이"], rows)
        if diffs:
            print(f"차이: 중앙값 {statistics.median(diffs):,.0f}, 최소 {min(diffs):,}, 최대 {max(diffs):,} ({len(diffs)}표본)\n")


if __name__ == "__main__":
    main()
