#!/usr/bin/env python3
"""v3 DLQ·차량 보류 분석. bench/dlq/sweep.sh 결과 → 마크다운 (표준 출력)

사용: python3 bench/dlq/analyze.py
입력: bench/dlq/raw/{A,B,C}/{구성}/{base,r1,r2,r3}/
  {구성}-r1-sim.log, -r1-events.json(/admin/events), -r1-stats.json(/admin/stats), -r1-group.txt(컨슈머 그룹, 앱 끄기 전),
  {구성}-chunk_log.csv, -vehicle_hold.csv, -dlq_messages.txt(실행 전후 끝 오프셋 사이 DLQ 메시지), -infra.log, -retry.log, -dlq.log,
  -r1-bg.log(B: pause/unpause 시각, C: inject 시각)
정의
- 지연: chunk_log processed_at − produced_at (모든 상태 포함). p50·p99는 같은 차량 집합 안에서 계산
- 이벤트 비교: (vehicleId, type, occurredAt, geofenceId) 다중집합. "같다" = 대상 차량을 뺀 나머지 차량의 이벤트가 기준 실행과 정확히 같음
- 커밋 위치: 앱을 끄기 전(시뮬레이터 종료 + 3초) kafka-consumer-groups의 telemetry 파티션별 LAG
"""
import csv, json, os, re, statistics, sys
from collections import Counter, defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "bench", "tail"))
from analyze import ts, ms, pct  # noqa: E402

RAW = os.path.join(ROOT, "bench", "dlq", "raw")
GOLDEN = os.path.join(ROOT, "simulator", "data", "golden", "seed42-v100")
TRUTH_EVENTS = 600
A_CONFIGS = [("v3a-na", "partition (v3-A)"), ("v3b-20s", "watermark 20s"), ("v3h-20s", "hybrid 20s")]
FAULT_VEHICLE, FAULT_SEQ, RETRY_KEY = "car-007", 20, ("car-023", 10)
UNREADABLE_VEHICLE = "car-050"


def run_dir(phase, cfg, run):
    return os.path.join(RAW, phase, cfg, run)


def load(phase, cfg, run):
    d = run_dir(phase, cfg, run)
    p = lambda suffix: os.path.join(d, f"{cfg}{suffix}")
    if not os.path.exists(p("-r1-sim.log")) or not os.path.exists(p("-chunk_log.csv")):
        return None
    v = {"dir": d}
    with open(p("-r1-sim.log")) as f:
        for line in f:
            if "| reordered + c8" in line:
                row = [c.strip() for c in re.sub(r"^.*?\] [^|]*", "", line).strip().strip("|").split("|")]
                v.update(missing=float(row[3].rstrip("%")), fp=int(row[6]), trip=float(row[9].rstrip("%")))
            m = re.search(r"processed \d+/\d+ in (\d+)ms after replay", line)
            if m:
                v["wait"] = int(m.group(1))
            m = re.search(r"Started SimulatorApplication", line)
            if m and "sim_start" not in v:
                v["sim_start"] = ts(line.split()[0])
    if "missing" not in v:
        return None
    v["stats"] = json.load(open(p("-r1-stats.json")))["data"]
    v["events"] = Counter(tuple(e.get(k) for k in ("vehicleId", "type", "occurredAt", "geofenceId"))
                          for e in json.load(open(p("-r1-events.json")))["data"])
    chunks = []
    with open(p("-chunk_log.csv")) as f:
        for c in csv.DictReader(f):
            chunks.append({"vehicle": c["vehicle_id"], "seq": int(c["chunk_seq"]), "partition": int(c["kafka_partition"]),
                           "offset": int(c["kafka_offset"]), "produced": ts(c["produced_at"]),
                           "processed": ts(c["processed_at"]), "status": c["status"]})
    for c in chunks:
        c["lat"] = ms(c["processed"] - c["produced"])
    v["chunks"] = chunks
    v["status"] = Counter(c["status"] for c in chunks)
    with open(p("-vehicle_hold.csv")) as f:
        v["holds"] = list(csv.DictReader(f))
    v["dlq"] = []
    if os.path.exists(p("-dlq_messages.txt")):
        with open(p("-dlq_messages.txt")) as f:
            for line in f:
                if not line.strip():
                    continue
                reason = re.search(r"dlq-reason:([A-Z_]+)", line)
                src = re.search(r"dlq-source:(\d+)@(\d+)", line)
                part = re.search(r"Partition:(\d+)", line)
                key = line.rstrip("\n").split("\t")[-1]
                v["dlq"].append({"reason": reason.group(1) if reason else None, "key": key,
                                 "src_partition": int(src.group(1)) if src else None,
                                 "src_offset": int(src.group(2)) if src else None,
                                 "dlq_partition": int(part.group(1)) if part else None})
    v["lines"] = {}
    for tag in ("infra", "retry", "dlq", "conflict"):
        f = p(f"-{tag}.log")
        v["lines"][tag] = open(f).read().splitlines() if os.path.exists(f) else []
    v["lag"] = {}
    if os.path.exists(p("-r1-group.txt")):
        for line in open(p("-r1-group.txt")):
            cols = line.split()
            if len(cols) >= 6 and cols[1] == "telemetry" and cols[2].isdigit():
                v["lag"][int(cols[2])] = (int(cols[3]), int(cols[4]), int(cols[5]))
    v["bg"] = {}
    if os.path.exists(p("-r1-bg.log")):
        for line in open(p("-r1-bg.log")):
            m = re.match(r"(pause|unpause|inject|injected|stop|stopped|start|started|ready|healthy) (\S+)", line)
            if m:
                v["bg"][m.group(1)] = ts(m.group(2))
    return v


def events_without(v, vehicles):
    return Counter({k: n for k, n in v["events"].items() if k[0] not in vehicles})


def lat_stats(chunks):
    xs = sorted(c["lat"] for c in chunks)
    return (pct(xs, .5), pct(xs, .99), xs[-1]) if xs else (float("nan"),) * 3


def lag_text(v):
    if not v["lag"]:
        return "–"
    lags = [l for _, _, l in v["lag"].values()]
    return f"{sum(lags)} (파티션 {len(lags)}개)"


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(map(str, r)) + " |")
    print()


def seq_ranges(seqs):
    seqs = sorted(seqs)
    out, i = [], 0
    while i < len(seqs):
        j = i
        while j + 1 < len(seqs) and seqs[j + 1] == seqs[j] + 1:
            j += 1
        out.append(f"#{seqs[i]}" if i == j else f"#{seqs[i]}~#{seqs[j]}")
        i = j + 1
    return ", ".join(out) or "–"


def truth_counts():
    truth = Counter()
    with open(os.path.join(GOLDEN, "ground-truth.jsonl")) as f:
        for line in f:
            truth[json.loads(line)["vehicleId"]] += 1
    chunks = Counter()
    with open(os.path.join(GOLDEN, "telemetry.jsonl")) as f:
        for line in f:
            chunks[json.loads(line)["vehicleId"]] += 1
    return truth, chunks


def common_row(v, base):
    return [v["status"].get("PROCESSED", 0), v["status"].get("LATE", 0), v["status"].get("FAILED", 0),
            v["status"].get("HELD", 0), len(v["chunks"]), len(v["holds"]), len(v["dlq"]),
            f"{v['missing']:.1f}%", v["fp"], f"{v['trip']:.1f}%",
            f"{v['stats']['latencyP50Ms']:,.1f}", f"{v['stats']['latencyP99Ms']:,.0f}",
            f"{max(c['lat'] for c in v['chunks']):,.0f}", f"{v['wait']:,}" if "wait" in v else "–", lag_text(v)]


COMMON_HEADER = ["PROCESSED", "LATE", "FAILED", "HELD", "chunk_log", "vehicle_hold", "DLQ 메시지", "누락률", "오탐", "트립",
                 "p50 ms", "p99 ms", "최대 지연 ms", "완료 대기 ms", "커밋 LAG 합"]


def phase_a(truth, golden_chunks):
    print("## A. 묶음 실패 격리\n")
    data = {(cfg, run): load("A", cfg, run) for cfg, _ in A_CONFIGS for run in ("base", "r1", "r2", "r3")}
    label = dict(A_CONFIGS)

    print("### 회차별 공통\n")
    rows = []
    for cfg, _ in A_CONFIGS:
        for run in ("base", "r1", "r2", "r3"):
            v = data[(cfg, run)]
            if v:
                rows.append([label[cfg], run] + common_row(v, data[(cfg, "base")]))
    table(["구성", "실행"] + COMMON_HEADER, rows)

    print(f"### {FAULT_VEHICLE} (묶음 {golden_chunks[FAULT_VEHICLE]}개, 정답 이벤트 {truth[FAULT_VEHICLE]}개)\n")
    rows = []
    for cfg, _ in A_CONFIGS:
        for run in ("r1", "r2", "r3"):
            v = data[(cfg, run)]
            if not v:
                continue
            mine = {c["seq"]: c for c in v["chunks"] if c["vehicle"] == FAULT_VEHICLE}
            failed = [s for s, c in mine.items() if c["status"] == "FAILED"]
            held = [s for s, c in mine.items() if c["status"] == "HELD"]
            after_not_held = [f"#{s} {c['status']}" for s, c in sorted(mine.items()) if s > FAULT_SEQ and c["status"] != "HELD"]
            before_held = [s for s in held if s < FAULT_SEQ]
            dlq_mine = Counter(m["reason"] for m in v["dlq"] if m["key"] == FAULT_VEHICLE)
            fail_at = next((c["processed"] for c in mine.values() if c["status"] == "FAILED"), None)
            arrived_before_fail_after_seq = sorted(s for s, c in mine.items()
                                                   if s > FAULT_SEQ and fail_at and c["status"] != "HELD")
            rows.append([label[cfg], run, seq_ranges(failed), len(held), seq_ranges(held),
                         ", ".join(after_not_held) or "없음", seq_ranges(before_held),
                         f"FAILED {dlq_mine.get('FAILED', 0)} + HELD {dlq_mine.get('HELD', 0)}",
                         "같다" if dlq_mine.get("FAILED", 0) == len(failed) and dlq_mine.get("HELD", 0) == len(held) else "다르다",
                         sum(n for k, n in v["events"].items() if k[0] == FAULT_VEHICLE)])
    table(["구성", "실행", "FAILED 번호", "HELD 수", "HELD 번호", f"#{FAULT_SEQ}보다 큰 번호 중 HELD 아닌 것",
           f"#{FAULT_SEQ}보다 작은 번호 중 HELD", "DLQ 메시지 (차량 key)", "DLQ = chunk_log FAILED + HELD", "탐지 이벤트 수"], rows)
    for cfg, _ in A_CONFIGS:
        v = data[(cfg, "base")]
        if v:
            print(f"- {label[cfg]} base(fault 없음)의 {FAULT_VEHICLE} 탐지 이벤트 수: "
                  f"{sum(n for k, n in v['events'].items() if k[0] == FAULT_VEHICLE)}")
    print()

    print(f"### {RETRY_KEY[0]}#{RETRY_KEY[1]} (처음 2번 실패)\n")
    rows = []
    tag = f"{RETRY_KEY[0]}#{RETRY_KEY[1]} "
    for cfg, _ in A_CONFIGS:
        for run in ("r1", "r2", "r3"):
            v = data[(cfg, run)]
            if not v:
                continue
            retry = [l for l in v["lines"]["retry"] if tag in l]
            c = next((c for c in v["chunks"] if (c["vehicle"], c["seq"]) == RETRY_KEY), None)
            attempts = ", ".join(re.search(r"attempt (\d+/\d+)", l).group(1) for l in retry)
            rows.append([label[cfg], run, len(retry), attempts or "–", c["status"] if c else "없음",
                         f"{c['lat']:,.0f}" if c else "–",
                         sum(1 for m in v["dlq"] if m["key"] == RETRY_KEY[0]),
                         sum(1 for h in v["holds"] if h["vehicle_id"] == RETRY_KEY[0])])
    table(["구성", "실행", "[retry] 줄", "attempt", "chunk_log 상태", "지연 ms", f"DLQ 메시지 ({RETRY_KEY[0]})",
           f"vehicle_hold ({RETRY_KEY[0]})"], rows)

    print(f"### {FAULT_VEHICLE}을 뺀 99대 탐지 이벤트 (기준 = 같은 구성 base)\n")
    rows = []
    for cfg, _ in A_CONFIGS:
        base = data[(cfg, "base")]
        for run in ("r1", "r2", "r3"):
            v = data[(cfg, run)]
            if not v or not base:
                continue
            a, b = events_without(v, {FAULT_VEHICLE}), events_without(base, {FAULT_VEHICLE})
            only_run, only_base = a - b, b - a
            rows.append([label[cfg], run, sum(a.values()), sum(b.values()),
                         "같다" if a == b else "다르다", sum(only_run.values()), sum(only_base.values()),
                         "; ".join(f"{k[0]} {k[1]} {k[2]}" for k in list((only_run + only_base).keys())[:6]) or "–"])
    table(["구성", "실행", "이벤트 수", "base 이벤트 수", "base와", "이 실행에만", "base에만", "다른 이벤트 (최대 6개)"], rows)

    print(f"### {FAULT_VEHICLE}과 같은 파티션의 다른 차량 지연\n")
    rows = []
    for cfg, _ in A_CONFIGS:
        for run in ("base", "r1", "r2", "r3"):
            v = data[(cfg, run)]
            if not v:
                continue
            part = next(c["partition"] for c in v["chunks"] if c["vehicle"] == FAULT_VEHICLE)
            same = [c for c in v["chunks"] if c["partition"] == part and c["vehicle"] != FAULT_VEHICLE]
            others = [c for c in v["chunks"] if c["partition"] != part]
            p50, p99, mx = lat_stats(same)
            o50, o99, _ = lat_stats(others)
            cur, end, lag = v["lag"].get(part, (None, None, None))
            rows.append([label[cfg], run, part, len({c["vehicle"] for c in same}), len(same),
                         f"{p50:,.1f}", f"{p99:,.0f}", f"{mx:,.0f}", f"{o50:,.1f}", f"{o99:,.0f}",
                         f"{cur} / {end} (LAG {lag})" if cur is not None else "–"])
    table(["구성", "실행", "파티션", "다른 차량 수", "묶음 수", "p50 ms", "p99 ms", "최대 ms",
           "다른 파티션 p50 ms", "다른 파티션 p99 ms", "그 파티션 커밋 / 끝 오프셋"], rows)

    print("### 정확도: base와의 차이\n")
    rows = []
    for cfg, _ in A_CONFIGS:
        base = data[(cfg, "base")]
        for run in ("r1", "r2", "r3"):
            v = data[(cfg, run)]
            if not v or not base:
                continue
            ev = lambda x: sum(n for k, n in x["events"].items() if k[0] == FAULT_VEHICLE)
            rows.append([label[cfg], run, f"{base['missing']:.1f}% → {v['missing']:.1f}%",
                         f"{(v['missing'] - base['missing']) / 100 * TRUTH_EVENTS:+.1f}",
                         f"{base['fp']} → {v['fp']}", f"{v['fp'] - base['fp']:+d}",
                         f"{base['trip']:.1f}% → {v['trip']:.1f}%",
                         f"{ev(base)} → {ev(v)}", truth[FAULT_VEHICLE]])
    table(["구성", "실행", "누락률", "누락 차이(약, 개)", "오탐", "오탐 차이", "트립",
           f"{FAULT_VEHICLE} 탐지 이벤트 (base → 이 실행)", f"{FAULT_VEHICLE} 정답 이벤트"], rows)
    return data


B_PHASES = [
    ("B", "B0. 조용한 구간 pause (시뮬레이터 시작 30초 뒤 docker pause 5초)", "pause", "unpause"),
    ("B1", "B1. DB 응답 정지, 바쁜 구간 (시뮬레이터 시작 8초 뒤 docker pause 5초)", "pause", "unpause"),
    ("B2", "B2. DB 연결 끊김, 바쁜 구간, FailureClassifier 수정 전 (시뮬레이터 시작 8초 뒤 docker stop -t 2 → 5초 뒤 docker start)", "stop", "ready"),
    ("B2b", "B2b. DB 연결 끊김, 바쁜 구간, FailureClassifier 수정 후 71ec27a (B2와 같은 조건)", "stop", "ready"),
    ("B2c", "B2c. DB 연결 끊김, 바쁜 구간, 트랜잭션 예외 분류·로그 스택 60b34c4 (B2와 같은 조건)", "stop", "ready"),
]

# FailureClassifier의 instanceof 규칙 (60b34c4). 원인 체인의 클래스 이름이 이 이름과 같으면 그 규칙에 걸린 것으로 적는다
CLASSIFIER_RULES = [
    "org.springframework.dao.TransientDataAccessException", "org.springframework.dao.DataAccessResourceFailureException",
    "org.springframework.transaction.TransactionException", "org.hibernate.TransactionException",
    "org.springframework.dao.RecoverableDataAccessException", "org.hibernate.exception.JDBCConnectionException",
    "java.sql.SQLTransientConnectionException", "java.sql.SQLNonTransientConnectionException",
]


def tagged_stacks(path, tag):
    """tag 줄과 그 뒤 스택에서 (태그 줄, [(클래스, 메시지), ...] 원인 체인, 'Suppressed' 줄 수)를 뽑는다"""
    lines = open(path, errors="replace").read().splitlines()
    out = []
    for i, line in enumerate(lines):
        if tag not in line or not re.match(r"^\S+\s+(WARN|ERROR|INFO)\s", line):
            continue
        chain, supp = [], 0
        for nxt in lines[i + 1:]:
            if re.match(r"^\d{4}-\d\d-\d\dT", nxt):
                break
            m = re.match(r"^(?:Caused by: )?([a-zA-Z_$][\w.$]*(?:Exception|Error|Throwable)):?\s?(.*)$", nxt)
            if m:
                chain.append((m.group(1), m.group(2)))
            elif nxt.lstrip().startswith("Suppressed:"):
                supp += 1
        out.append((line, chain, supp))
    return out


def stack_chains(runs, tag):
    rows = []
    for run, v in runs.items():
        by_key = {(c["vehicle"], str(c["seq"])): c for c in v["chunks"]}
        for line, chain, supp in tagged_stacks(app_log(v), tag):
            m = re.search(r"\[\w+\] (\S+)#(\d+)", line)
            c = by_key.get(m.groups()) if m else None
            t = ts(line.split()[0])
            hit = next((f"{name} (깊이 {d})" for d, (name, _) in enumerate(chain) if name in CLASSIFIER_RULES), "없음")
            sqlstate = [re.search(r"SQLState[:=]\s*(\S+)", msg) for _, msg in chain]
            rows.append([run, f"{m.group(1)}#{m.group(2)}" if m else "–",
                         f"{ms(t - v['bg']['stop']) / 1000:+.3f}" if "stop" in v["bg"] else "–",
                         " ← ".join(f"{name.split('.')[-1]}: {msg}".replace("|", "/") for name, msg in chain) or "(스택 없음)",
                         ", ".join(x.group(1) for x in sqlstate if x) or "로그에 없음", supp, hit,
                         c["status"] if c else "–",
                         f"{ms(c['processed'] - v['bg']['stop']) / 1000:+.2f}" if c and "stop" in v["bg"] else "–"])
    return rows


def app_log(v, cfg="v3h-20s"):
    return os.path.join(v["dir"], "logs", f"{cfg}-r1-app.log")


def warn_kinds(path):
    """WARN·ERROR 줄을 (레벨, 로거, 메시지 앞부분)으로 묶는다. 숫자·차량 번호는 지운다"""
    kinds = Counter()
    for line in open(path, errors="replace"):
        m = re.match(r"^\S+\s+(WARN|ERROR)\s+\d+\s+---\s+\[[^\]]*\]\s+\[[^\]]*\]\s+(\S+)\s+:\s?(.*)", line)
        if not m:
            continue
        msg = re.sub(r"car-\d+#\d+", "car-N#N", m.group(3))
        msg = re.sub(r"@[0-9a-f]+", "@…", msg)
        msg = re.sub(r"\d+", "N", msg)[:150]
        kinds[(m.group(1), m.group(2).split(".")[-1], msg)] += 1
    return kinds


def tag_lines(path, tag):
    return [l for l in open(path, errors="replace") if tag in l]


def dist_text(xs):
    xs = sorted(xs)
    return f"{xs[0]:,.0f} ~ {pct(xs, .5):,.0f} ~ {pct(xs, .99):,.0f} ~ {xs[-1]:,.0f}" if xs else "–"


def hhmmss(t):
    return t.astimezone().strftime("%H:%M:%S.%f")[:-3] if t else "–"


def phase_b(base):
    print("## B. 인프라 장애 (hybrid 20s × 3회)\n")
    if base:
        print(f"기준: A의 hybrid 20s base — 누락률 {base['missing']:.1f}% / 오탐 {base['fp']} / 트립 {base['trip']:.1f}%, "
              f"최대 지연 {max(c['lat'] for c in base['chunks']):,.0f}ms, chunk_log {len(base['chunks'])}\n")
    print("장애 구간 = 시작(pause·stop 명령 직전 시각) ~ 끝(B0·B1: unpause 명령이 끝난 시각, B2: docker start 뒤 pg_isready가 처음 성공한 시각).\n"
          "재개 = 장애 끝 뒤 첫 processed_at − 장애 끝. 지연 분포는 최소 ~ 중앙 ~ p99 ~ 최대 (ms).\n")
    out = {}
    for phase, title, k_start, k_end in B_PHASES:
        runs = {r: load(phase, "v3h-20s", r) for r in ("r1", "r2", "r3")}
        runs = {r: v for r, v in runs.items() if v}
        if not runs:
            continue
        out[phase] = runs
        print(f"### {title}\n")
        rows, rows2 = [], []
        for run, v in runs.items():
            t0 = min(c["produced"] for c in v["chunks"])
            fs, fe = v["bg"].get(k_start), v["bg"].get(k_end)
            prod = [c for c in v["chunks"] if fs <= c["produced"] <= fe]
            proc_in = [c for c in v["chunks"] if fs <= c["processed"] <= fe]
            head = sum(1 for c in proc_in if ms(c["processed"] - fs) <= 100)
            tail = sum(1 for c in proc_in if ms(fe - c["processed"]) <= 100 and ms(c["processed"] - fs) > 100)
            mid = len(proc_in) - head - tail
            retry = tag_lines(log := app_log(v), "[retry]")
            retry_kind = Counter(re.search(r"attempt \d+/\d+ (\S+)", l).group(1) for l in retry)
            retried = sorted({re.search(r"\[retry\] (\S+)#(\d+)", l).groups() for l in retry})
            by_key = {(c["vehicle"], str(c["seq"])): c for c in v["chunks"]}
            retried_txt = ", ".join(f"{a}#{b} {by_key[(a, b)]['status'] if (a, b) in by_key else '없음'}" for a, b in retried) or "–"
            after = sorted((c for c in v["chunks"] if c["processed"] > fe), key=lambda c: c["processed"])
            resume = ms(after[0]["processed"] - fe) if after else None
            burst = [c for c in after if ms(c["processed"] - fe) <= 1000]
            top = max(v["chunks"], key=lambda c: c["lat"])
            infra = tag_lines(log, "[infra]")
            infra_kind = Counter(re.search(r"\[infra\] \S+ partition=\d+ offset=\d+ (\S+)", l).group(1) for l in infra)
            same = ("같다" if base and v["events"] == base["events"] else "다르다")
            rows.append([run, f"{hhmmss(fs)} ~ {hhmmss(fe)}", f"{ms(fe - fs) / 1000:.2f}",
                         f"{ms(fs - v['sim_start']) / 1000:.1f} / {ms(fs - t0) / 1000:.1f}",
                         len(infra), ", ".join(f"{k} ×{n}" for k, n in sorted(infra_kind.items())) or "–",
                         len(tag_lines(log, "[dedup]")), len(tag_lines(log, "[conflict]")),
                         f"{len(retry)}" + (f" ({', '.join(f'{k} ×{n}' for k, n in retry_kind.items())}; {retried_txt})" if retry else ""),
                         len(v["dlq"]), len(v["holds"]), len(v["chunks"]), dict(v["status"]),
                         f"{v['missing']:.1f}% / {v['fp']} / {v['trip']:.1f}%", same, lag_text(v)])
            rows2.append([run, len(prod), dist_text([c["lat"] for c in prod]), f"{len(proc_in)} ({head} / {mid} / {tail})",
                          f"{resume:,.0f}" if resume is not None else "–", len(burst),
                          f"{top['lat']:,.0f} ({top['vehicle']}#{top['seq']})"])
        table(["실행", "장애 구간", "길이 s", "시작 시각 s (시뮬레이터 시작 / 첫 produced 기준)", "[infra] 줄", "[infra] 예외별",
               "[dedup] 줄", "[conflict] 줄", "[retry] 줄 (예외; 묶음 최종 상태)", "DLQ", "vehicle_hold", "chunk_log", "상태", "누락률 / 오탐 / 트립",
               "이벤트: 기준과", "커밋 LAG 합"], rows)
        table(["실행", "장애 중 produced 묶음", "그 묶음 지연 ms", "장애 중 processed_at 묶음 (시작 뒤 100ms 안 / 그 사이 / 끝 전 100ms 안)", "재개 ms",
               "장애 끝 뒤 1초 안 processed 묶음", "최대 지연 ms (묶음)"], rows2)
        if phase in ("B2", "B2b", "B2c"):
            rows3 = []
            for run, v in runs.items():
                b = v["bg"]
                after_start = sorted((c for c in v["chunks"] if c["processed"] > b["start"]), key=lambda c: c["processed"])
                n_down = sum(1 for c in v["chunks"] if b["stop"] <= c["processed"] <= b["start"])
                n_up = sum(1 for c in v["chunks"] if b["start"] < c["processed"] <= b["ready"])
                rows3.append([run, hhmmss(b.get("stop")), f"{ms(b['stopped'] - b['stop']) / 1000:.2f}",
                              f"{ms(b['start'] - b['stop']) / 1000:.2f}", f"{ms(b['started'] - b['stop']) / 1000:.2f}",
                              f"{ms(b['ready'] - b['stop']) / 1000:.2f}", f"{ms(b['healthy'] - b['stop']) / 1000:.2f}",
                              f"{ms(after_start[0]['processed'] - b['start']) / 1000:.2f}" if after_start else "–", n_down, n_up])
            table(["실행", "stop 시각", "stopped (s, stop 기준)", "start", "started", "ready (pg_isready)", "healthy",
                   "start 뒤 첫 processed_at (s)", "stop ~ start 사이 processed", "start ~ ready 사이 processed"], rows3)
        if phase == "B2c":
            for tag in ("[infra]", "[retry]"):
                rows4 = stack_chains(runs, tag)
                if rows4:
                    print(f"{tag} 줄의 스택: 원인 체인 (위 → 원인 순, 클래스 이름은 마지막 부분만)\n")
                    table(["실행", "묶음", "로그 시각 − stop (s)", "원인 체인 (클래스: 메시지)", "SQLState", "Suppressed",
                           "FailureClassifier 규칙과 이름이 같은 첫 클래스", "묶음 최종 상태", "processed_at − stop (s)"], rows4)
        kinds = Counter()
        for v in runs.values():
            for k, n in warn_kinds(app_log(v)).items():
                kinds[k] += 0
        per_run = {r: warn_kinds(app_log(v)) for r, v in runs.items()}
        keys = sorted({k for c in per_run.values() for k in c})
        if keys:
            print("WARN·ERROR 종류별 (실행마다 줄 수, 숫자는 N으로 바꿈)\n")
            table(["레벨", "로거", "메시지 앞부분"] + list(runs), [[k[0], k[1], k[2].replace("|", "/")] + [per_run[r].get(k, 0) for r in runs] for k in keys])
        else:
            print("WARN·ERROR 줄: 세 실행 모두 0\n")
        for run, v in runs.items():
            hist = Counter(int(ms(c["produced"] - min(x["produced"] for x in v["chunks"])) / 1000) // 5 * 5 for c in v["chunks"])
            if run == "r1":
                print(f"- r1 첫 produced 기준 5초 구간별 produced 묶음 수: " + ", ".join(f"{k}s {hist.get(k, 0)}" for k in range(0, max(hist) + 5, 5)))
        print()
    return out


def read_gap_logs(v, cfg="v3h-20s"):
    out = []
    for f in ("gap_timeout", "gap_watermark"):
        path = os.path.join(v["dir"], f"{cfg}-{f}.log")
        if os.path.exists(path):
            for line in open(path):
                m = re.match(r"(\S+)\s.*gap (timeout|watermark) (\S+) skip #(\d+)~#(\d+)", line)
                if m:
                    out.append({"t": ts(m.group(1)), "reason": m.group(2), "vehicle": m.group(3),
                                "seqs": range(int(m.group(4)), int(m.group(5)) + 1)})
    return sorted(out, key=lambda g: g["t"])


def late_causes(base, b_data):
    print("## B. LATE 묶음과 빈 번호 포기\n")
    print("포기 = 앱 로그 `[reorder] gap {timeout|watermark}`. 시각 차이는 초. 장애 시작·끝은 B 표와 같다 "
          "(B2·B2b의 start = docker start 명령 직전). 재개 = 장애 시작 + 100ms 뒤 첫 processed_at.\n")
    rows, rows2 = [], []
    sets = [("A base", "A", base, None, None)] + [
        (f"{ph} {r}", ph, v, ks, ke) for ph, _, ks, ke in B_PHASES if ph != "B" for r, v in b_data.get(ph, {}).items()]
    for name, ph, v, ks, ke in sets:
        if not v:
            continue
        gaps = read_gap_logs(v)
        late = {(c["vehicle"], c["seq"]): c for c in v["chunks"] if c["status"] == "LATE"}
        skipped = {(g["vehicle"], s) for g in gaps for s in g["seqs"]}
        reasons = Counter(g["reason"] for g in gaps)
        row = [name, len(late), ", ".join(f"{k} {n}" for k, n in sorted(reasons.items())) or "0", len(skipped),
               "같다" if set(late) == skipped else f"다르다 (LATE만 {len(set(late) - skipped)}, 포기만 {len(skipped - set(late))})"]
        if ks:
            fs, fe = v["bg"][ks], v["bg"][ke]
            resume = min((c["processed"] for c in v["chunks"] if ms(c["processed"] - fs) > 100), default=None)
            to = [g for g in gaps if g["reason"] == "timeout"]
            to_late = [late[(g["vehicle"], s)] for g in to for s in g["seqs"] if (g["vehicle"], s) in late]
            rng = lambda xs: f"{min(xs):+.3f} ~ {max(xs):+.3f}" if xs else "–"
            row += [len(to), rng([ms(g["t"] - fe) / 1000 for g in to]),
                    rng([ms(g["t"] - v["bg"]["start"]) / 1000 for g in to]) if "start" in v["bg"] else "–",
                    rng([ms(g["t"] - resume) / 1000 for g in to]) if resume else "–",
                    f"{sum(1 for c in to_late if fs <= c['produced'] < fe)} / {len(to_late)}",
                    rng([ms(c["produced"] - fe) / 1000 for c in to_late])]
        else:
            row += ["–"] * 6
        rows.append(row)
        for g in gaps:
            for sq in g["seqs"]:
                c = late.get((g["vehicle"], sq))
                rows2.append([name, g["reason"], f"{g['vehicle']}#{sq}", c["status"] if c else "chunk_log에 LATE 아님",
                              f"{ms(g['t'] - v['bg'][ke]) / 1000:+.3f}" if ks else "–",
                              f"{ms(c['produced'] - v['bg'][ke]) / 1000:+.3f}" if (ks and c) else "–"])
    table(["실행", "LATE", "포기 (이유별 줄 수)", "포기 번호 수", "LATE 묶음 = 포기 번호", "timeout 포기",
           "timeout 포기 시각 − 장애 끝", "− docker start", "− 재개", "timeout 포기 LATE 중 produced가 장애 구간 안", "그 produced − 장애 끝"], rows)
    print("포기한 번호별\n")
    table(["실행", "이유", "번호", "chunk_log 상태", "포기 시각 − 장애 끝 (s)", "produced − 장애 끝 (s)"], rows2)


def phase_c(base):
    print(f"## C. 역직렬화 실패 (hybrid 20s, 시뮬레이터 시작 30초 뒤 key={UNREADABLE_VEHICLE}, value=not-json 1건)\n")
    v = load("C", "v3h-20s", "r1")
    if not v:
        print("(데이터 없음)\n")
        return None
    inject = v["bg"].get("inject")
    mine = sorted((c for c in v["chunks"] if c["vehicle"] == UNREADABLE_VEHICLE), key=lambda c: c["seq"])
    part = mine[0]["partition"] if mine else None
    dlq_reason = Counter((m["key"], m["reason"]) for m in v["dlq"])
    unread = [m for m in v["dlq"] if m["reason"] == "UNREADABLE"]
    holds = [h for h in v["holds"] if h["vehicle_id"] == UNREADABLE_VEHICLE]
    first_held = next((c for c in mine if c["status"] == "HELD"), None)
    t0 = min(c["produced"] for c in v["chunks"])
    rel = lambda t: f"{t.astimezone().strftime('%H:%M:%S.%f')[:-3]} ({ms(t - t0) / 1000:.1f}s)"
    last_proc = max((c for c in mine if c["status"] != "HELD"), key=lambda c: c["processed"], default=None)
    table(["항목", "값"], [
        ["주입 시각 (시뮬레이터 시작 기준 / 첫 produced 기준)",
         f"{inject.astimezone().strftime('%H:%M:%S.%f')[:-3]} ({ms(inject - v['sim_start']) / 1000:.1f}s / {ms(inject - t0) / 1000:.1f}s)" if inject else "–"],
        ["vehicle_hold", "; ".join(f"{h['vehicle_id']} chunk_seq={h['chunk_seq'] or 'NULL'} reason={h['reason']}" for h in v["holds"]) or "없음"],
        ["DLQ 메시지 (key, 이유)", ", ".join(f"{k} {r} ×{n}" for (k, r), n in sorted(dlq_reason.items())) or "없음"],
        ["UNREADABLE 원래 위치 (partition@offset)", ", ".join(f"{m['src_partition']}@{m['src_offset']}" for m in unread) or "–"],
        [f"{UNREADABLE_VEHICLE} 묶음 파티션", part],
        [f"{UNREADABLE_VEHICLE} chunk_log 상태", dict(Counter(c["status"] for c in mine))],
        [f"{UNREADABLE_VEHICLE} HELD 번호", seq_ranges([c["seq"] for c in mine if c["status"] == "HELD"])],
        [f"{UNREADABLE_VEHICLE} HELD 아닌 번호", seq_ranges([c["seq"] for c in mine if c["status"] != "HELD"])],
        [f"{UNREADABLE_VEHICLE} HELD 아닌 마지막 묶음 (번호, 오프셋, produced, processed)",
         f"#{last_proc['seq']}, {last_proc['offset']}, {rel(last_proc['produced'])}, {rel(last_proc['processed'])}" if last_proc else "–"],
        [f"{UNREADABLE_VEHICLE} 첫 HELD 묶음 (번호, 오프셋, produced, processed)",
         f"#{first_held['seq']}, {first_held['offset']}, {rel(first_held['produced'])}, {rel(first_held['processed'])}" if first_held else "–"],
        [f"{UNREADABLE_VEHICLE} 오프셋 < UNREADABLE 오프셋인 묶음 중 HELD",
         sum(1 for c in mine if unread and c["offset"] < unread[0]["src_offset"] and c["status"] == "HELD")],
        [f"{UNREADABLE_VEHICLE} 오프셋 > UNREADABLE 오프셋인 묶음 중 HELD 아님",
         sum(1 for c in mine if unread and c["offset"] > unread[0]["src_offset"] and c["status"] != "HELD")],
        ["chunk_log / 상태", f"{len(v['chunks'])} / {dict(v['status'])}"],
        ["누락률 / 오탐 / 트립", f"{v['missing']:.1f}% / {v['fp']} / {v['trip']:.1f}%"
         + (f" (기준 {base['missing']:.1f}% / {base['fp']} / {base['trip']:.1f}%)" if base else "")],
        [f"{UNREADABLE_VEHICLE}을 뺀 99대 이벤트: 기준과",
         ("같다" if events_without(v, {UNREADABLE_VEHICLE}) == events_without(base, {UNREADABLE_VEHICLE}) else "다르다") if base else "–"],
        [f"{UNREADABLE_VEHICLE} 탐지 이벤트 (기준 → 이 실행)",
         f"{sum(n for k, n in base['events'].items() if k[0] == UNREADABLE_VEHICLE) if base else '–'} → "
         f"{sum(n for k, n in v['events'].items() if k[0] == UNREADABLE_VEHICLE)}"],
        ["커밋 LAG 합", lag_text(v)],
        ["[infra] / [retry] / [conflict] 줄", f"{len(v['lines']['infra'])} / {len(v['lines']['retry'])} / {len(v['lines']['conflict'])}"],
    ])
    return v


def main():
    truth, golden_chunks = truth_counts()
    print(f"정답 이벤트: {FAULT_VEHICLE} {truth[FAULT_VEHICLE]}개, {UNREADABLE_VEHICLE} {truth[UNREADABLE_VEHICLE]}개, "
          f"{RETRY_KEY[0]} {truth[RETRY_KEY[0]]}개 (전체 {sum(truth.values())}). "
          f"묶음: {FAULT_VEHICLE} {golden_chunks[FAULT_VEHICLE]}개, {UNREADABLE_VEHICLE} {golden_chunks[UNREADABLE_VEHICLE]}개\n")
    a = phase_a(truth, golden_chunks)
    base = a.get(("v3h-20s", "base"))
    b_data = phase_b(base)
    phase_c(base)
    late_causes(base, b_data)


if __name__ == "__main__":
    main()
