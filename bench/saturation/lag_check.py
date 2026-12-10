#!/usr/bin/env python3
"""쌓인 묶음의 파티션 안 이벤트 시간 뒤처짐. 실행 하나의 오프셋 구간을 telemetry 토픽에서 다시 읽는다.

사용: python3 bench/saturation/lag_check.py {실행 폴더 …}   (예: bench/saturation/raw/v1000/hybrid-c3/r1)
- 오프셋 구간: 그 실행의 chunk_log(logs/chunk_log.csv.gz)에서 파티션별 최소~최대 오프셋 (빈틈 없이 묶음 수와 같아야 한다)
- 메시지: kafka-console-consumer --partition p --offset 최소 --max-messages 개수 (print.offset)
- lastRecordedAt: 묶음의 points·states recordedAt 최댓값 (없으면 sentAt) — v3 ChunkMeta와 같은 방식
- 뒤처짐 = 파티션 안에서 오프셋 순서대로 본 lastRecordedAt 누적 최대 − 그 묶음의 lastRecordedAt (초, 0 이상)
결과: 실행 폴더에 lag_check.json (요약), logs/lag_by_offset.csv.gz (묶음별, git 제외), 표준 출력에 요약
"""
import csv, gzip, json, os, subprocess, sys
from collections import defaultdict
from datetime import datetime


def inst(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def pct(xs, p):
    if not xs:
        return float("nan")
    k = (len(xs) - 1) * p
    lo = int(k); hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def run(d):
    ranges = defaultdict(list)
    late = set()
    for c in csv.DictReader(gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt")):
        ranges[int(c["kafka_partition"])].append(int(c["kafka_offset"]))
        if c["status"] == "LATE":
            late.add((c["vehicle_id"], int(c["chunk_seq"])))
    rows = []
    for p in sorted(ranges):
        lo, hi, n = min(ranges[p]), max(ranges[p]), len(ranges[p])
        assert hi - lo + 1 == n, f"partition {p}: offsets not contiguous"
        proc = subprocess.Popen(["docker", "exec", "fms-kafka", "kafka-console-consumer", "--bootstrap-server", "localhost:9092",
                                 "--topic", "telemetry", "--partition", str(p), "--offset", str(lo), "--max-messages", str(n),
                                 "--property", "print.offset=true", "--timeout-ms", "60000"],
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        mx, got = None, 0
        for line in proc.stdout:
            off, _, val = line.rstrip("\n").partition("\t")
            off = int(off.split(":")[1])
            m = json.loads(val)
            times = [inst(x["recordedAt"]) for x in (m.get("points") or []) + (m.get("states") or []) if x.get("recordedAt")]
            last = max(times) if times else inst(m["sentAt"])
            mx = last if mx is None or last > mx else mx
            rows.append((p, off, m["vehicleId"], int(m["chunkSeq"]), last.isoformat(), (mx - last).total_seconds()))
            got += 1
        proc.wait()
        assert got == n, f"partition {p}: read {got}/{n}"
    with gzip.open(os.path.join(d, "logs", "lag_by_offset.csv.gz"), "wt") as f:
        w = csv.writer(f)
        w.writerow(["partition", "offset", "vehicle_id", "chunk_seq", "last_recorded_at", "behind_s"])
        w.writerows(rows)
    lags = sorted(r[5] for r in rows)
    over = {(r[2], r[3]) for r in rows if r[5] > 20}
    over_eq = {(r[2], r[3]) for r in rows if r[5] >= 20}
    late_lag = sorted(r[5] for r in rows if (r[2], r[3]) in late)
    per_part = {}
    for p in sorted(ranges):
        xs = sorted(r[5] for r in rows if r[0] == p)
        per_part[p] = {"n": len(xs), "p50": pct(xs, .5), "p99": pct(xs, .99), "max": xs[-1], "over20": sum(1 for x in xs if x > 20)}
    s = {"dir": d, "chunks": len(rows), "p50": pct(lags, .5), "p90": pct(lags, .9), "p99": pct(lags, .99), "max": lags[-1],
         "zero": sum(1 for x in lags if x == 0), "over20": len(over), "ge20": len(over_eq), "late": len(late),
         "late_and_over20": len(late & over), "late_not_over20": len(late - over), "over20_not_late": len(over - late),
         "late_behind_min": late_lag[0] if late_lag else None, "late_behind_max": late_lag[-1] if late_lag else None,
         "per_partition": per_part,
         "hist": {k: sum(1 for x in lags if lo_ <= x < hi_) for k, lo_, hi_ in
                  (("0", 0, 1e-9), ("0~1s", 1e-9, 1), ("1~5s", 1, 5), ("5~10s", 5, 10), ("10~20s", 10, 20), ("20~30s", 20, 30), ("30s~", 30, 1e9))}}
    json.dump(s, open(os.path.join(d, "lag_check.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in s.items() if k != "per_partition"}, ensure_ascii=False))


for d in sys.argv[1:]:
    run(d)
