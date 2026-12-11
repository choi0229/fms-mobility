#!/usr/bin/env python3
"""
v3 리밸런스 4c 분석. python3 bench/rebalance/analyze.py > bench/results/rebalance.md 용 표 (관찰 절은 손으로)

입력: $RAW/{S0|OUT|TERM|KILL}/r{n}/  (RAW 기본 bench/rebalance/raw, 저장소 루트 기준. bench/rebalance/run.sh 결과)
정의:
- 이벤트 = run.sh가 chunk_log n_live_tup > 50,000을 본 시각 (meta event=). 모든 시각은 이벤트 기준 초(+ 뒤, − 앞)
- 기동 = 처음 인스턴스들의 app_start 중 가장 이른 것
- 파티션 멈춤 (a) = 그 파티션에서 이벤트 전 마지막 processed_at → 이벤트 뒤 첫 processed_at
  파티션 멈춤 (b) = 이벤트 −5s ~ +120s 사이 그 파티션의 processed_at 간격 중 가장 긴 것 (시작 시각 함께)
  처리 인스턴스 = 간격 앞 마지막 행·뒤 첫 행의 processed_by (chunk_log는 (vehicle_id, chunk_seq)당 한 행이라 재처리된 묶음은 처음 처리한 인스턴스로 남는다)
- 전체 멈춤 = 이벤트 −10s ~ +120s 사이 연속한 processed_at(전체) 간격 중 가장 긴 것
- 10초 구간 처리량 = 기동 기준 processed_at 10초 구간 묶음 수
"""
import csv, gzip, json, os, re, statistics, sys
from collections import Counter, defaultdict
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAW = os.path.join(ROOT, os.environ.get("RAW", "bench/rebalance/raw"))
SCENS = ("S0", "OUT", "TERM", "KILL")
LOGT = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)([+-]\d\d:\d\d)")


def pts(s):
    s = s.strip()
    if s.endswith("+00"):
        s = s[:-3]
    if "." in s:
        h, f = s.split(".")
        s = h + "." + f.ljust(6, "0")[:6]
    return datetime.fromisoformat(s + "+00:00").timestamp()


def logt(line):
    m = LOGT.match(line)
    if not m:
        return None
    h, f = m.group(1).split(".")
    return datetime.fromisoformat(h + "." + f.ljust(6, "0")[:6] + m.group(2)).timestamp()


def meta(d):
    m = {}
    for i, l in enumerate(open(os.path.join(d, "meta.txt"))):
        if i == 0:
            m.update(x.split("=", 1) for x in l.split() if "=" in x)
        elif "=" in l:
            k, v = l.rstrip("\n").split("=", 1)
            m[k] = v
    return m


def result_row(d, label):
    for l in open(os.path.join(d, "verify_result.txt")):
        if l.startswith(f"| {label} "):
            c = [x.strip() for x in l.strip().strip("|").split("|")]
            return {"missing": c[3], "dup": c[4], "order": c[5], "fp": c[6], "p": c[7], "r": c[8], "trip": c[9]}
    return None


def load(scen, run):
    d = os.path.join(RAW, scen, run)
    if not os.path.exists(os.path.join(d, "verify_result.txt")) or not os.path.exists(os.path.join(d, "logs", "chunk_log.csv.gz")):
        return None
    m = meta(d)
    v = {"scen": scen, "run": run, "dir": d, "m": m}
    ev = float(m["event"].split()[0]) if m.get("event") else None
    v["ev"] = ev
    starts = [float(m[k]) for k in ("app_start_a", "app_start_b") if k in m]
    first_start = float(m["app_start_a"]) if scen == "OUT" else min(starts)
    v["start"] = first_start
    rows = []
    with gzip.open(os.path.join(d, "logs", "chunk_log.csv.gz"), "rt") as f:
        for c in csv.DictReader(f):
            rows.append((pts(c["processed_at"]), int(c["kafka_partition"]), int(c["kafka_offset"]), c["processed_by"], c["status"]))
    rows.sort()
    v["n"] = len(rows)
    v["status"] = Counter(r[4] for r in rows)
    v["by_inst"] = Counter(r[3] for r in rows)
    v["last"] = rows[-1][0]
    v["first"] = rows[0][0]
    v["n_at_event"] = sum(1 for r in rows if r[0] <= ev) if ev else None
    v["bins"] = Counter(int((r[0] - first_start) // 10) for r in rows)
    # 파티션별 멈춤
    parts = defaultdict(list)
    for r in rows:
        parts[r[1]].append(r)
    v["part"] = {}
    for p, rs in sorted(parts.items()):
        before = [r for r in rs if r[0] <= ev]
        after = [r for r in rs if r[0] > ev]
        a = (after[0][0] - before[-1][0], before[-1][3], after[0][3], before[-1][0] - ev, after[0][0] - ev) if before and after else None
        win = [r for r in rs if ev - 5 <= r[0] <= ev + 120]
        best = None
        for x, y in zip(win, win[1:]):
            g = y[0] - x[0]
            if best is None or g > best[0]:
                best = (g, x[0] - ev, x[3], y[3])
        insts_after = Counter(r[3] for r in after)
        v["part"][p] = {"a": a, "b": best, "after_insts": insts_after}
    win = [r[0] for r in rows if ev - 10 <= r[0] <= ev + 120]
    gaps = [(y - x, x - ev) for x, y in zip(win, win[1:])]
    v["halt"] = max(gaps) if gaps else None

    # 결과 행·태그
    v["res"] = result_row(d, scen)
    tags = defaultdict(dict)
    for l in open(os.path.join(d, "tags.txt")):
        mm = re.match(r"(app-\w) (.+) (\d+)$", l.strip())
        if mm:
            tags[mm.group(1)][mm.group(2)] = int(mm.group(3))
    v["tags"] = tags
    tsum = lambda k: sum(t.get(k, 0) for t in tags.values())
    v["tsum"] = tsum
    sj = lambda f: json.load(open(os.path.join(d, f))).get("data", {})
    v["dup_a"] = sj("stats.json").get("duplicatesSkipped")
    v["dup_b"] = sj("stats-b.json").get("duplicatesSkipped") if os.path.exists(os.path.join(d, "stats-b.json")) else None
    off = lambda f: sum(int(l.rsplit(":", 1)[1]) for l in open(os.path.join(d, f)) if l.count(":") == 2)
    v["dlq"] = off("dlq_after.txt") - off("dlq_before.txt")
    v["hold"] = max(0, sum(1 for _ in open(os.path.join(d, "vehicle_hold.csv"))) - 1)

    # dedup 위치
    dd = defaultdict(list); dd_t = []
    for inst in ("app-a", "app-b"):
        f = os.path.join(d, f"{inst}-dedup.log")
        if not os.path.exists(f):
            continue
        for l in open(f):
            mm = re.search(r"partition=(\d+) offset=(\d+)", l)
            if mm:
                dd[(inst, int(mm.group(1)))].append(int(mm.group(2)))
                t = logt(l)
                if t:
                    dd_t.append(t - ev)
    v["dedup_loc"] = dd
    v["dedup_t"] = (min(dd_t), max(dd_t)) if dd_t else None

    # 리밸런스·재정렬 로그
    v["rlog"] = {}
    for inst in ("app-a", "app-b"):
        f = os.path.join(d, f"{inst}-rebalance.log")
        if not os.path.exists(f):
            continue
        ev_lines = []
        for l in open(f):
            t = logt(l)
            if t is None:
                continue
            msg = None
            if "[rebalance] revoked" in l:
                msg = "[rebalance] revoked " + l.split("revoked", 1)[1].strip()
            elif "[rebalance] lost" in l:
                msg = "[rebalance] lost " + l.split("lost", 1)[1].strip()
            elif "[reorder] drop queues" in l:
                msg = "drop queues " + l.split("drop queues", 1)[1].split("(")[0].strip()
            elif "[reorder] stall" in l:
                msg = "stall " + l.split("stall", 1)[1].split(",")[0].strip()
            elif "Adding newly assigned partitions" in l:
                msg = "assigned " + l.split("partitions:", 1)[1].strip()
            elif "Revoke previously assigned partitions" in l:
                msg = "revoke " + l.split("partitions", 1)[1].strip()
            elif "Lost previously assigned partitions" in l:
                msg = "lost " + l.split("partitions", 1)[1].strip()
            if msg:
                ev_lines.append((t - ev, msg))
        v["rlog"][inst] = ev_lines
    # [reorder] rebalance 줄 (계속 맡는 파티션의 대기 보정, 9ae31b5~). 앱 로그 전체(logs/app-X.log)에서 읽는다
    v["rb"] = {}
    for inst in ("app-a", "app-b"):
        f = os.path.join(d, "logs", f"{inst}.log")
        if not os.path.exists(f):
            continue
        xs = []
        for l in open(f, errors="replace"):
            if "[reorder] rebalance" not in l:
                continue
            mm = re.search(r"partition=(\d+) (\d+)ms, gap timers shifted vehicles=(\d+)", l)
            t = logt(l)
            if mm and t:
                xs.append((t - ev, int(mm.group(1)), int(mm.group(2)), int(mm.group(3))))
        v["rb"][inst] = xs
    # 커밋 거절 (a363539~: [commit] deferred). 스레드별 (이벤트 기준 시각, 파티션들), 그리고 kafka-clients "Failing OffsetCommit" 줄 수
    v["deferred"] = {}
    v["failing"] = {}
    for inst in ("app-a", "app-b"):
        f = os.path.join(d, "logs", f"{inst}.log")
        if not os.path.exists(f):
            continue
        xs = defaultdict(list)
        nf = 0
        for l in open(f, errors="replace"):
            if "Failing OffsetCommit" in l:
                nf += 1
            elif "[commit] deferred" in l:
                th = re.search(r"\[ntainer#(0-\d+)-C-1\]", l)
                t = logt(l)
                xs[th.group(1) if th else "?"].append((t - ev, l.rsplit(":", 1)[1].strip()))
        v["deferred"][inst] = dict(xs)
        v["failing"][inst] = nf
    # gap 포기 줄 이벤트 뒤 30초 안
    v["gap30"] = {}
    for inst in ("app-a", "app-b"):
        f = os.path.join(d, "logs", f"{inst}-gap.log")
        if os.path.exists(f):
            ts = [logt(l) for l in open(f)]
            v["gap30"][inst] = sum(1 for t in ts if t and 0 <= t - ev <= 30)
    # WARN/ERROR
    v["warn"] = {}
    for inst in ("app-a", "app-b"):
        f = os.path.join(d, f"{inst}-warn_error.log")
        if os.path.exists(f):
            c = Counter()
            for l in open(f):
                body = re.sub(r"^\S+\s+(WARN|ERROR)\s+\d+ --- \[[^\]]*\] \[[^\]]*\] ", r"\1 ", l.strip())
                body = re.sub(r"\d+", "N", body)[:110]
                c[body] += 1
            v["warn"][inst] = c
    # 통계 고정
    pg = [x for x in csv.DictReader(open(os.path.join(d, "pg_tables.csv"))) if x["relname"] == "chunk_log"]
    q0, q1 = v["first"], v["last"]
    win = [x for x in pg if q0 - 5 <= float(x["t"]) <= q1 + 5]
    v["seq_max"] = max((int(b["seq_scan"]) - int(a["seq_scan"]) for a, b in zip(win, win[1:])), default=None)
    v["seq_sum"] = int(win[-1]["seq_scan"]) - int(win[0]["seq_scan"]) if win else None
    v["idx_sum"] = int(win[-1]["idx_scan"]) - int(win[0]["idx_scan"]) if win else None
    pre = open(os.path.join(d, "pre_start_stats.txt")).read().splitlines()[2:]
    v["pre"] = {l.split("|")[0]: l.split("|")[2] for l in pre}
    v["restored"] = (float(m["stats_restored"]) - ev, m.get("stats_restored_n_live")) if m.get("stats_restored") else None
    return v


def table(h, rows):
    print("| " + " | ".join(h) + " |")
    print("|" + "---|" * len(h))
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")
    print()


def ranges(xs):
    xs = sorted(set(xs))
    out = []
    s = p = xs[0]
    for x in xs[1:]:
        if x == p + 1:
            p = x
            continue
        out.append((s, p)); s = p = x
    out.append((s, p))
    return ", ".join(f"{a}" if a == b else f"{a}~{b}" for a, b in out)


def main():
    runs = []
    for r in sorted({x for s in SCENS if os.path.isdir(os.path.join(RAW, s)) for x in os.listdir(os.path.join(RAW, s))}):
        for s in SCENS:
            v = load(s, r) if os.path.isdir(os.path.join(RAW, s, r)) else None
            if v:
                runs.append(v)
    runs.sort(key=lambda v: (SCENS.index(v["scen"]), v["run"]))
    s0 = [v["last"] - v["start"] for v in runs if v["scen"] == "S0"]
    s0med = statistics.median(s0) if s0 else None

    print("## 시나리오별 요약 (3회 나란히, S0 대비)\n")
    rows = []
    for s in SCENS:
        vs = [v for v in runs if v["scen"] == s]
        if not vs:
            continue
        j = lambda f: " · ".join(f(v) for v in vs)
        rows.append([s, len(vs),
                     j(lambda v: f"{v['n']:,}"),
                     j(lambda v: f"{v['res']['missing']}/{v['res']['dup']}/{v['res']['order']}"),
                     j(lambda v: f"{v['res']['fp']}/{v['res']['trip']}"),
                     j(lambda v: str(v["status"].get("LATE", 0))),
                     j(lambda v: str(v["tsum"]("[dedup]"))),
                     j(lambda v: f"{v['last'] - v['start']:.1f}"),
                     j(lambda v: f"{v['last'] - v['start'] - s0med:+.1f}") if s0med else "–",
                     j(lambda v: f"{v['halt'][0]:.2f}" if v["halt"] else "–"),
                     j(lambda v: f"{max(p['b'][0] for p in v['part'].values() if p['b']):.2f}"),
                     j(lambda v: str(v["tsum"]("[reorder] drop queues"))),
                     j(lambda v: str(v["tsum"]("[reorder] gap timeout")))])
    table(["시나리오", "회차 수", "chunk_log 행", "누락/중복/순서 오류", "오탐/트립", "LATE", "[dedup] 줄 합", "기동 → 마지막 처리 s",
           f"S0 중앙값({s0med:.1f}s) 대비 s" if s0med else "S0 대비", "전체 처리 멈춤 최장 s (이벤트 −10~+120s)", "파티션 멈춤 (b) 최장 s",
           "drop queues 줄", "gap timeout 줄"], rows)

    print("## 실행별: 정확도·상태·포기\n")
    rows = []
    for v in runs:
        r = v["res"]; t = v["tsum"]
        rows.append([v["scen"], v["run"], f"{v['n']:,}", "같다" if v["n"] == 161894 else "다르다", f"{r['missing']} / {r['dup']} / {r['order']}",
                     f"{r['fp']} / {r['p']} / {r['r']} / {r['trip']}", dict(v["status"]), t("[reorder] gap timeout"), t("[reorder] gap watermark"),
                     ", ".join(f"{k} {n:,}" for k, n in sorted(v["by_inst"].items()))])
    table(["시나리오", "회차", "chunk_log 행", "= 161,894", "누락 / 중복 / 순서 오류", "오탐 / P / R / 트립", "status", "gap timeout 줄", "gap watermark 줄", "processed_by별 행"], rows)

    print("## 실행별: 중복\n")
    rows = []
    for v in runs:
        tg = v["tags"]
        loc = "; ".join(f"{inst[-1]} p{p} {len(offs):,}개 ({min(offs)}~{max(offs)}, 범위 {max(offs) - min(offs) + 1:,})" for (inst, p), offs in sorted(v["dedup_loc"].items())) or "–"
        rows.append([v["scen"], v["run"], " / ".join(f"{i[-1]} {tg[i].get('[dedup]', 0)}" for i in sorted(tg)), v["tsum"]("[dedup]"),
                     f"a {v['dup_a']}" + (f", b {v['dup_b']}" if v["dup_b"] is not None else ""),
                     f"{v['dedup_t'][0]:+.1f} ~ {v['dedup_t'][1]:+.1f}" if v["dedup_t"] else "–", loc])
    table(["시나리오", "회차", "[dedup] 줄 (인스턴스별)", "합", "duplicatesSkipped (/admin/stats, 끝날 때 살아 있는 인스턴스)", "[dedup] 줄 시각 (이벤트 기준 s)",
           "재전달 묶음 위치 (인스턴스 파티션 개수 (오프셋))"], rows)

    print("## 실행별: 이벤트·리밸런스 타임라인 (이벤트 기준 s)\n")
    for v in runs:
        m = v["m"]
        print(f"### {v['scen']} {v['run']}\n")
        extra = []
        for k in ("event_app_up_b", "event_signal", "event_b_exited"):
            if k in m:
                val = m[k]
                mm = re.match(r"([\d.]+)(.*)", val)
                extra.append(f"{k} {float(mm.group(1)) - v['ev']:+.2f}s{mm.group(2)}" if mm and k != "event_signal" else f"{k} {val}")
        print(f"- 이벤트: 기동 {v['ev'] - v['start']:.1f}s 뒤, n_live {m.get('event_n_live')}, 이벤트 시각까지 processed_at 행 {v['n_at_event']:,}. " + "; ".join(extra))
        for inst, ls in v["rlog"].items():
            sel = [x for x in ls if -10 <= x[0] <= 120]
            print(f"- {inst}: " + ("; ".join(f"{t:+.2f} {msg}" for t, msg in sel) or "이벤트 −10~+120s 안 줄 없음"))
        print()
        rows = []
        for p, x in v["part"].items():
            a, b = x["a"], x["b"]
            rows.append([p, f"{a[0]:.2f} ({a[3]:+.2f} → {a[4]:+.2f})" if a else "–", f"{a[1]} → {a[2]}" if a else "–",
                         f"{b[0]:.2f} (시작 {b[1]:+.2f})" if b else "–", f"{b[2]} → {b[3]}" if b else "–",
                         ", ".join(f"{k} {n:,}" for k, n in sorted(x["after_insts"].items()))])
        table(["파티션", "멈춤 (a) s (마지막 → 첫)", "(a) 처리 인스턴스", "멈춤 (b) 최장 s", "(b) 처리 인스턴스", "이벤트 뒤 processed_by별 행"], rows)

    print("## 실행별: 전체 처리 멈춤·10초 구간 처리량·끝까지 걸린 시간\n")
    rows = []
    for v in runs:
        ek = int((v["ev"] - v["start"]) // 10)
        bins = ", ".join((f"**{k * 10}s {v['bins'][k]:,}**" if k == ek else f"{k * 10}s {v['bins'][k]:,}") for k in range(0, max(v["bins"]) + 1))
        rows.append([v["scen"], v["run"], f"{v['halt'][0]:.2f} (시작 {v['halt'][1]:+.2f})" if v["halt"] else "–", f"{v['first'] - v['start']:.2f}",
                     f"{v['last'] - v['start']:.1f}", f"{v['last'] - v['start'] - s0med:+.1f}" if s0med else "–", bins])
    table(["시나리오", "회차", "전체 처리 멈춤 최장 s (이벤트 기준 시작)", "기동 → 첫 처리 s", "기동 → 마지막 처리 s", "S0 중앙값 대비 s", "10초 구간 처리 묶음 (기동 기준, 굵게 = 이벤트가 든 구간)"], rows)

    print("## 실행별: 재정렬 버퍼·기타 로그\n")
    rows = []
    for v in runs:
        tg = v["tags"]
        per = lambda k: " / ".join(f"{i[-1]} {tg[i].get(k, 0)}" for i in sorted(tg))
        dq = "; ".join(f"{inst[-1]} {t:+.2f} {msg}" for inst, ls in v["rlog"].items() for t, msg in ls if msg.startswith("drop queues")) or "–"
        stl = "; ".join(f"{inst[-1]} {t:+.2f} {msg}" for inst, ls in v["rlog"].items() for t, msg in ls if msg.startswith("stall")) or "–"
        rows.append([v["scen"], v["run"], per("[reorder] drop queues"), dq, per("[reorder] stall"), stl,
                     " / ".join(f"{i[-1]} {n}" for i, n in sorted(v["gap30"].items())),
                     per("[rebalance] revoked"), per("[rebalance] lost"), per("[commit] rejected")])
    table(["시나리오", "회차", "drop queues 줄", "drop queues 시각·내용", "stall 줄", "stall 시각", "gap 포기 줄 (이벤트 뒤 30s 안)",
           "[rebalance] revoked 줄", "[rebalance] lost 줄", "[commit] rejected 줄"], rows)

    print("## 실행별: [reorder] rebalance 줄 (계속 맡는 파티션의 gap 대기 보정)\n")
    rows = []
    for v in runs:
        for inst, xs in sorted(v["rb"].items()):
            rows.append([v["scen"], v["run"], inst[-1], len(xs),
                         "; ".join(f"{t:+.2f} p{p} {ms:,}ms 차량 {n}" for t, p, ms, n in xs) or "–"])
    table(["시나리오", "회차", "인스턴스", "줄", "이벤트 기준 시각 · 파티션 · 보정 ms · 밀린 차량 수"], rows)

    print("## 실행별: 커밋 거절 ([commit] deferred, 스레드별)\n")
    rows = []
    for v in runs:
        for inst in sorted(v["deferred"]):
            xs = v["deferred"][inst]
            n = sum(len(x) for x in xs.values())
            if n == 0 and v["failing"].get(inst, 0) == 0:
                continue
            rows.append([v["scen"], v["run"], inst[-1], v["failing"].get(inst, 0), n,
                         "; ".join(f"{th} {len(x)}줄 {x[0][0]:+.2f}~{x[-1][0]:+.2f} ({', '.join(sorted({y[1] for y in x}))})" for th, x in sorted(xs.items())) or "–"])
    table(["시나리오", "회차", "인스턴스", "Failing OffsetCommit 줄", "[commit] deferred 줄", "스레드별 줄 수 · 처음~끝 (이벤트 기준 s) · 파티션"], rows)

    print("## 실행별: DLQ·vehicle_hold·[infra]·[retry]·[conflict]·WARN/ERROR\n")
    rows = []
    for v in runs:
        t = v["tsum"]
        w = "; ".join(f"{inst[-1]}: " + ", ".join(f"{msg} ×{n}" for msg, n in c.most_common(4)) for inst, c in v["warn"].items() if c) or "없음"
        rows.append([v["scen"], v["run"], v["dlq"], v["hold"], t("[infra]"), t("[retry]"), t("[conflict]"), v["m"].get("lag_after", "–"), w])
    table(["시나리오", "회차", "DLQ 메시지", "vehicle_hold 행", "[infra]", "[retry]", "[conflict]", "끝 LAG 합", "WARN/ERROR (숫자는 N, 상위 4)"], rows)

    print("## 통계 고정 확인\n")
    rows = []
    for v in runs:
        p = v["pre"]
        rows.append([v["scen"], v["run"], " / ".join(p.get(k, "?") for k in ("chunk_log", "vehicle_state", "trip_event", "vehicle_hold")),
                     f"{v['restored'][0]:+.1f}s / {v['restored'][1]}" if v["restored"] else "–", f"{v['seq_sum']:,} / {v['idx_sum']:,}", v["seq_max"]])
    table(["시나리오", "회차", "기동 직전 reltuples (chunk_log / vehicle_state / trip_event / vehicle_hold)", "autovacuum 되돌림 (이벤트 기준) / 그때 n_live",
           "chunk_log seq + / idx + (처리 구간)", "seq 5초 표본당 최대"], rows)


if __name__ == "__main__":
    main()
