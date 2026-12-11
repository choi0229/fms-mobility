#!/usr/bin/env python3
"""
[reorder] stall 줄마다, 그 시각 그 스레드가 맡은 파티션과 처리 간격을 본다. bench/results/rebalance-coop.md 용 표

사용: python3 bench/rebalance/stalls.py 실행디렉터리...   (각 디렉터리에 logs/app-*.log, logs/chunk_log.csv.gz)
정의:
- 스레드 = stall 줄의 스레드 이름 ntainer#0-K-C-1. 같은 앱 로그의 consumer-v3-event-(K+1) 줄로 맡은 파티션을 따라간다
  ("Adding newly assigned partitions" → 더함, "Revoke/Lost previously assigned partitions" → 뺌). 맡은 파티션 = stall 줄 시각의 집합
- 인스턴스 = 앱 로그 이름(app-a → v3-a, app-b → v3-b). chunk_log는 processed_by가 그 인스턴스인 행만 쓴다
- 멈춘 파티션 간격 = 그 파티션의 stall 줄 시각 앞 마지막 processed_at → 시각 뒤(−0.05s 포함) 첫 processed_at, 그 두 행의 오프셋 차
  뒤 행이 없으면(그 인스턴스에서 그 파티션 처리가 끝난 뒤) 마지막 processed_at과 stall 줄까지 시간을 적고, 아래 칸은 마지막 처리 → stall 줄 구간으로 본다
- 같은 스레드 다른 파티션 = 그 간격 안 processed_at 행 수(파티션별)
- 스레드 전체 최장 간격 = 그 간격 안(양끝 포함) 스레드가 맡은 모든 파티션 processed_at을 합쳐 본 연속 간격 중 가장 긴 것
- 인스턴스 전체 최장 간격 = 같은 구간에서 그 인스턴스 모든 행으로 본 것
processed_at은 재정렬 버퍼에서 내보내 DB에 쓴 시각이라, 레코드를 받은 시각(poll)과 같지 않다.
"""
import csv, gzip, os, re, sys
from collections import defaultdict
from datetime import datetime

LOGT = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)([+-]\d\d:\d\d)")
THREAD = re.compile(r"\[ntainer#0-(\d+)-C-1\]")
CLIENT = re.compile(r"clientId=consumer-v3-event-(\d+)")


def logt(line):
    m = LOGT.match(line)
    if not m:
        return None
    h, f = m.group(1).split(".")
    return datetime.fromisoformat(h + "." + f.ljust(6, "0")[:6] + m.group(2)).timestamp()


def pts(s):
    s = s.strip()
    if s.endswith("+00"):
        s = s[:-3]
    if "." in s:
        h, f = s.split(".")
        s = h + "." + f.ljust(6, "0")[:6]
    return datetime.fromisoformat(s + "+00:00").timestamp()


def parts_of(text):
    return {int(x) for x in re.findall(r"telemetry-(\d+)", text)}


def main():
    print("| 실행 | 인스턴스 | stall 줄 시각 | 파티션 · ms | 스레드 · 맡은 파티션 | 멈춘 파티션 processed_at 간격 s (오프셋 차) | 같은 스레드 다른 파티션 행 (간격 안) | 스레드 전체 최장 간격 s | 인스턴스 전체 최장 간격 s |")
    print("|---|---|---|---|---|---|---|---|---|")
    for d in sys.argv[1:]:
        name = os.path.relpath(d)
        rows = defaultdict(list)  # (inst, partition) -> [(t, offset)]
        inst_rows = defaultdict(list)
        with gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt") as f:
            for c in csv.DictReader(f):
                t = pts(c["processed_at"])
                rows[(c["processed_by"], int(c["kafka_partition"]))].append((t, int(c["kafka_offset"])))
                inst_rows[c["processed_by"]].append(t)
        for v in rows.values():
            v.sort()
        for v in inst_rows.values():
            v.sort()
        for app in sorted(x for x in os.listdir(os.path.join(d, "logs")) if re.fullmatch(r"app-\w\.log", x)):
            inst = "v3-" + app[4]
            owned = defaultdict(set)
            for line in open(os.path.join(d, "logs", app), errors="replace"):
                t = logt(line)
                if t is None:
                    continue
                cm = CLIENT.search(line)
                if cm and "Adding newly assigned partitions" in line:
                    owned[int(cm.group(1)) - 1] |= parts_of(line.split("partitions:", 1)[1])
                elif cm and ("Revoke previously assigned partitions" in line or "Lost previously assigned partitions" in line):
                    owned[int(cm.group(1)) - 1] -= parts_of(line.split("partitions", 1)[1])
                elif "[reorder] stall partition=" in line:
                    k = int(THREAD.search(line).group(1))
                    mm = re.search(r"partition=(\d+) (\d+)ms", line)
                    p, ms = int(mm.group(1)), int(mm.group(2))
                    mine = sorted(owned[k])
                    pr = rows[(inst, p)]
                    before = [x for x in pr if x[0] < t - 0.05]
                    after = [x for x in pr if x[0] >= t - 0.05]
                    if not before:
                        gap = "앞 행 없음"; lo = hi = None
                    elif not after:
                        # 그 파티션의 처리가 이미 끝난 뒤: 마지막 처리 → stall 줄 시각
                        lo, hi = before[-1][0], t
                        gap = f"뒤 행 없음, 마지막 처리 {datetime.fromtimestamp(lo).strftime('%H:%M:%S.%f')[:-3]} ({t - lo:.2f}s 전)"
                    else:
                        lo, hi = before[-1][0], after[0][0]
                        gap = f"{hi - lo:.2f} ({after[0][1] - before[-1][1]})"
                    others, tmax, imax = "–", "–", "–"
                    if lo is not None:
                        others = ", ".join(f"p{q} {sum(1 for x in rows[(inst, q)] if lo < x[0] < hi):,}" for q in mine if q != p) or "없음"
                        ts = sorted(x[0] for q in mine for x in rows[(inst, q)] if lo <= x[0] <= hi)
                        tmax = f"{max((b - a for a, b in zip(ts, ts[1:])), default=0):.2f}"
                        it = [x for x in inst_rows[inst] if lo <= x <= hi]
                        imax = f"{max((b - a for a, b in zip(it, it[1:])), default=0):.2f}"
                    hhmm = datetime.fromtimestamp(t).strftime("%H:%M:%S.%f")[:-3]
                    print(f"| {name} | {inst} | {hhmm} | p{p} · {ms:,} | 0-{k} · {','.join(f'p{q}' for q in mine)} | {gap} | {others} | {tmax} | {imax} |")


if __name__ == "__main__":
    main()
