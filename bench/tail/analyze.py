#!/usr/bin/env python3
"""v3-B p99 꼬리 분석. chunk_log 덤프 + idle flush 로그 + 골든 데이터 → 마크다운 표 (표준 출력)

사용: python3 bench/tail/analyze.py v3b-10s 10    # 이름, 허용 지연(초)
      python3 bench/tail/analyze.py v3b-15s 15
입력 (bench/tail/raw/, bench/tail/dump.sh가 만든다)
  {이름}-chunk_log.csv   vehicle_id, chunk_seq, kafka_partition, kafka_offset, produced_at, processed_at, status
  {이름}-idle_flush.log  "[reorder] idle flush partition=P chunks=N" 줄 (앱 로그 시각 포함)
  simulator/data/golden/seed42-v100/telemetry.jsonl  → 묶음 last = points·states recordedAt의 최댓값
출력: 표준 출력(마크다운), raw/{이름}-slow.csv (3초 초과 묶음별 값)

정의
- 지연 = processed_at − produced_at. produced_at은 Kafka 레코드 타임스탬프(시뮬레이터 전송 시각)
- 백분위: 선형 보간 (PostgreSQL percentile_cont와 같은 방식)
- 분류: processed_at이 같은 파티션의 idle flush 로그 시각 ±100ms 안이면 idle, 아니면 watermark
- 도착 간격: 파티션 안에서 produced_at 순(같으면 offset 순) 연속 레코드 사이 간격
- 처리 직전 끊김: 같은 파티션에서 processed_at 이전에 마지막으로 produced된 레코드가 processed_at보다 1초 이상 앞
- 버퍼에 있는 동안 도착: 같은 파티션, offset이 더 크고 produced_at ≤ processed_at인 레코드
- max(last)@t: 같은 파티션에서 produced_at ≤ t (그 묶음 자신 포함)인 레코드의 last 최댓값
"""
import bisect, csv, json, os, re, sys
from collections import defaultdict
from datetime import datetime, timedelta

SLOW_MS = 3000
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAW = os.environ.get("RAW_DIR") or os.path.join(ROOT, "bench", "tail", "raw")  # RAW_DIR로 바꿀 수 있다
GOLDEN = os.path.join(ROOT, "simulator", "data", "golden", "seed42-v100", "telemetry.jsonl")


def ts(s):
    s = s.strip().replace(" ", "T").replace("Z", "+00:00")
    s = re.sub(r"([+-]\d\d)$", r"\1:00", s)
    s = re.sub(r"\.(\d+)", lambda m: "." + m.group(1).ljust(6, "0")[:6], s)  # python 3.9: 소수 6자리
    return datetime.fromisoformat(s)


def pct(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    k = (len(sorted_vals) - 1) * p
    lo = int(k); hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def ms(td):
    return td.total_seconds() * 1000


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(map(str, r)) + " |")
    print()


def main():
    name, lateness_s = sys.argv[1], float(sys.argv[2])
    lateness = timedelta(seconds=lateness_s)

    last_of = {}
    with open(GOLDEN) as f:
        for line in f:
            d = json.loads(line)
            times = [p["recordedAt"] for p in d.get("points") or []] + [s["recordedAt"] for s in d.get("states") or []]
            last_of[(d["vehicleId"], int(d["chunkSeq"]))] = max(ts(t) for t in times)

    rows = []
    with open(os.path.join(RAW, f"{name}-chunk_log.csv")) as f:
        for r in csv.DictReader(f):
            rows.append({"vehicle": r["vehicle_id"], "seq": int(r["chunk_seq"]), "part": int(r["kafka_partition"]),
                         "offset": int(r["kafka_offset"]), "produced": ts(r["produced_at"]),
                         "processed": ts(r["processed_at"]), "status": r["status"]})
    for r in rows:
        r["latency"] = ms(r["processed"] - r["produced"])
        r["last"] = last_of[(r["vehicle"], r["seq"])]

    flushes = defaultdict(list)  # part -> [(time, chunks)]
    flush_thread = {}            # part -> 컨슈머 스레드 이름 (idle flush 로그의 스레드)
    with open(os.path.join(RAW, f"{name}-idle_flush.log")) as f:
        for line in f:
            m = re.match(r"(\S+)\s.*\[\s*(\S*ntainer#\S+)\].*idle flush partition=(\d+) chunks=(\d+)", line)
            flushes[int(m.group(3))].append((ts(m.group(1)), int(m.group(4))))
            flush_thread[int(m.group(3))] = m.group(2)

    t0 = min(r["produced"] for r in rows)
    parts = sorted({r["part"] for r in rows})
    by_part = {p: sorted((r for r in rows if r["part"] == p), key=lambda r: (r["produced"], r["offset"])) for p in parts}
    for r in rows:
        near = [abs(ms(r["processed"] - t)) for t, _ in flushes[r["part"]]]
        r["how"] = "idle" if near and min(near) <= 100 else "watermark"
    slow = sorted((r for r in rows if r["latency"] > SLOW_MS), key=lambda r: (r["part"], r["produced"]))

    print(f"## {name} (허용 지연 {lateness_s:g}초)\n")
    print(f"묶음 {len(rows):,}개, 재생 시작(produced_at 최솟값) {t0.astimezone().strftime('%H:%M:%S.%f')[:-3]}, "
          f"마지막 produced_at +{ms(max(r['produced'] for r in rows) - t0) / 1000:.1f}s, "
          f"마지막 processed_at +{ms(max(r['processed'] for r in rows) - t0) / 1000:.1f}s\n")

    # 1. 지연 분포
    print("### 1. 파티션별 지연\n")
    out = []
    for p in parts + ["전체"]:
        rs = rows if p == "전체" else by_part[p]
        lat = sorted(r["latency"] for r in rs)
        out.append([p, len(rs), sum(r["status"] == "LATE" for r in rs), f"{pct(lat, .5):,.0f}", f"{pct(lat, .99):,.0f}",
                    f"{lat[-1]:,.0f}", sum(v > SLOW_MS for v in lat)])
    table(["파티션", "묶음", "LATE", "p50 ms", "p99 ms", "최대 ms", "3초 초과"], out)

    # 2. 시간 위치
    print("### 2. 3초 초과 묶음의 시간 위치 (produced_at − 재생 시작, 5초 구간 × 파티션)\n")
    bins = defaultdict(lambda: defaultdict(int))
    for r in slow:
        bins[int(ms(r["produced"] - t0) // 5000)][r["part"]] += 1
    all_bins = defaultdict(int)
    for r in rows:
        all_bins[int(ms(r["produced"] - t0) // 5000)] += 1
    out = [[f"{b * 5}~{b * 5 + 5}s", all_bins[b]] + [bins[b][p] or "" for p in parts] + [sum(bins[b].values())]
           for b in sorted(bins)]
    table(["구간", "전체 묶음"] + [f"P{p}" for p in parts] + ["합"], out)
    print(f"3초 초과 묶음이 없는 5초 구간은 생략. 전체 구간 수 {len(all_bins)}개 (0~{max(all_bins) * 5 + 5}s)\n")

    # 3. 분류
    print("### 3. 처리 경로 (idle flush 로그 ±100ms)\n")
    flush_total = sum(n for fl in flushes.values() for _, n in fl)
    out = []
    for label, rs in [("전체", rows), ("3초 초과", slow)]:
        idle = sum(r["how"] == "idle" for r in rs)
        out.append([label, len(rs), idle, len(rs) - idle, f"{idle / len(rs) * 100:.1f}%" if rs else "–"])
    table(["대상", "묶음", "idle", "watermark", "idle 비율"], out)
    print(f"idle flush 로그 {sum(len(v) for v in flushes.values())}줄, 로그에 적힌 chunks 합 {flush_total}개 "
          f"(±100ms 규칙으로 idle 분류된 묶음 {sum(r['how'] == 'idle' for r in rows)}개)\n")
    out = [[p, f"+{ms(t - t0) / 1000:.2f}s", n, sum(1 for r in by_part[p] if r["how"] == "idle" and abs(ms(r["processed"] - t)) <= 100),
            sum(1 for r in slow if r["part"] == p and abs(ms(r["processed"] - t)) <= 100)]
           for p in parts for t, n in flushes[p]]
    out.sort(key=lambda x: float(x[1][1:-1]))
    table(["파티션", "로그 시각", "chunks(로그)", "±100ms 묶음", "그중 3초 초과"], out)

    # 3-1. flush 시각과 마지막 도착 (스레드 = idle flush 로그의 컨슈머 스레드, 같은 스레드가 flush한 파티션끼리 묶음)
    print("#### 3-1. idle flush 시각 − 마지막 도착 (produced_at 기준)\n")
    thread_parts = defaultdict(set)
    for p, th in flush_thread.items():
        thread_parts[th].add(p)
    out = []
    for p in parts:
        th = flush_thread.get(p, "?")
        for t, n in flushes[p]:
            own = max(r["produced"] for r in by_part[p] if r["produced"] <= t)
            sib = max(r["produced"] for q in thread_parts[th] for r in by_part[q] if r["produced"] <= t)
            out.append([th, p, f"+{ms(t - t0) / 1000:.2f}s", f"+{ms(own - t0) / 1000:.2f}s", f"{ms(t - own) / 1000:.2f}s",
                        f"+{ms(sib - t0) / 1000:.2f}s", f"{ms(t - sib) / 1000:.2f}s"])
    out.sort(key=lambda x: float(x[2][1:-1]))
    table(["스레드", "파티션", "flush 시각", "이 파티션 마지막 도착", "flush − 이 파티션", "같은 스레드 파티션들 마지막 도착", "flush − 스레드"], out)

    # 4. 도착 간격
    print("### 4. 파티션별 1초 이상 도착 끊김 (produced_at 기준)\n")
    gaps = []
    for p in parts:
        rs = by_part[p]
        for a, b in zip(rs, rs[1:]):
            g = ms(b["produced"] - a["produced"])
            if g >= 1000:
                gaps.append([p, f"+{ms(a['produced'] - t0) / 1000:.2f}s", f"{g / 1000:.2f}s"])
    table(["파티션", "끊김 시작", "길이"], gaps)
    produced_sorted = {p: [r["produced"] for r in by_part[p]] for p in parts}
    for r in slow:
        ps = produced_sorted[r["part"]]
        i = bisect.bisect_right(ps, r["processed"]) - 1
        r["quiet_ms"] = ms(r["processed"] - ps[i])
    q = [r for r in slow if r["quiet_ms"] >= 1000]
    print(f"3초 초과 묶음 {len(slow)}개 중 처리 직전 1초 이상 도착 없음: {len(q)}개. "
          f"처리 직전 마지막 도착까지의 간격 최소 {min((r['quiet_ms'] for r in slow), default=0) / 1000:.2f}s, "
          f"최대 {max((r['quiet_ms'] for r in slow), default=0) / 1000:.2f}s\n")

    # 5. 버퍼에 있는 동안
    print("### 5. 3초 초과 묶음이 버퍼에 있는 동안 (produced_at ~ processed_at)\n")
    for r in slow:
        same = by_part[r["part"]]
        during = [x for x in same if x["offset"] > r["offset"] and x["produced"] <= r["processed"]]
        r["arrived"] = len(during)
        r["arrived_late"] = sum(x["status"] == "LATE" for x in during)
        r["maxlast_in"] = max(x["last"] for x in same if (x["produced"], x["offset"]) <= (r["produced"], r["offset"]))
        r["maxlast_out"] = max(x["last"] for x in same if x["produced"] <= r["processed"])
        r["wm_met"] = r["maxlast_out"] - lateness >= r["last"]
    out = [[r["part"], f"{r['vehicle']}#{r['seq']}", r["status"], f"+{ms(r['produced'] - t0) / 1000:.2f}s", f"{r['latency']:,.0f}",
            r["how"], f"{r['quiet_ms'] / 1000:.2f}", r["arrived"], r["arrived_late"],
            r["last"].strftime("%H:%M:%S"), r["maxlast_in"].strftime("%H:%M:%S"), r["maxlast_out"].strftime("%H:%M:%S"),
            "예" if r["maxlast_out"] > r["maxlast_in"] else "아니오", "예" if r["wm_met"] else "아니오"]
           for r in slow]
    table(["파티션", "묶음", "상태", "produced", "지연 ms", "경로", "직전 끊김 s", "도착", "그중 LATE",
           "자기 last", "max(last) 입수 시", "max(last) 처리 시", "max(last) 늘었나", "처리 시 max(last)−L ≥ last"], out)
    inc = sum(r["maxlast_out"] > r["maxlast_in"] for r in slow)
    met = sum(r["wm_met"] for r in slow)
    print(f"요약: 3초 초과 {len(slow)}개 중 버퍼에 있는 동안 max(last)가 늘어난 묶음 {inc}개, "
          f"처리 시점 기준 워터마크 조건(max(last)−{lateness_s:g}s ≥ last)을 만족한 묶음 {met}개. "
          f"버퍼에 있는 동안 도착 레코드 합 {sum(r['arrived'] for r in slow)}개, 그중 LATE {sum(r['arrived_late'] for r in slow)}개\n")

    with open(os.path.join(RAW, f"{name}-slow.csv"), "w", newline="") as f:
        w = csv.writer(f)
        keys = ["part", "vehicle", "seq", "offset", "status", "produced", "processed", "latency", "how", "quiet_ms",
                "arrived", "arrived_late", "last", "maxlast_in", "maxlast_out", "wm_met"]
        w.writerow(keys)
        for r in slow:
            w.writerow([r[k].isoformat() if isinstance(r[k], datetime) else r[k] for k in keys])


if __name__ == "__main__":
    main()
