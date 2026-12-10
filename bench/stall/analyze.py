#!/usr/bin/env python3
"""gap-timeout 정지 보정(stall-threshold) 분석. bench/stall/sweep.sh 결과 → 마크다운 (표준 출력)

사용: python3 bench/stall/analyze.py
입력: bench/stall/raw/{B1-hyb,B2-hyb,B2-seq-off,B2-seq-on,reg-hyb,reg-seq}/r{1,2,3}/
비교: bench/dlq/raw/{B1,B2c}/v3h-20s/r{n} (dlq.md B1·B2c), bench/dlq/raw/A/v3h-20s/base (이벤트 기준),
      bench/hybrid/raw/0.03/v3h-20s/r{n} (hybrid.md), bench/loss/raw/0.03/v3s-3s/r{n} (loss.md)
정의
- 지연: chunk_log processed_at − produced_at (모든 상태). p99(chunk_log)는 이 지연의 99백분위, p99(stats)는 앱 /admin/stats
- 포기: 앱 로그 `[reorder] gap {timeout|watermark} {차량} skip #a~#b`
- stall 줄: 앱 로그 `[reorder] stall partition={p} {ms}ms, gap timers shifted vehicles={n}`
- 장애 구간: pause ~ unpause(B1), stop ~ ready(B2). 이벤트 비교: (vehicleId, type, occurredAt, geofenceId) 다중집합
"""
import csv, json, os, re, sys
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "bench", "tail"))
from analyze import ts, ms, pct  # noqa: E402

STALL = os.path.join(ROOT, "bench", "stall", "raw")
DLQ = os.path.join(ROOT, "bench", "dlq", "raw")
RUNS = ("r1", "r2", "r3")
GROUPS = [  # (이름, cfg, 제목, 장애 시작 키, 끝 키)
    ("B1-hyb", "v3h-20s", "B1 hybrid 20s (pause 5초)", "pause", "unpause"),
    ("B2-hyb", "v3h-20s", "B2 hybrid 20s (stop → 5초 뒤 start)", "stop", "ready"),
    ("B2-seq-off", "v3s-3s", "B2 sequence 3s, 보정 끔 (stall-threshold=1h)", "stop", "ready"),
    ("B2-seq-on", "v3s-3s", "B2 sequence 3s, 보정 기본값 (2500ms)", "stop", "ready"),
]
REG = [("reg-hyb", "v3h-20s", "hybrid 20s drop 0.03", os.path.join(ROOT, "bench", "hybrid", "raw", "0.03", "v3h-20s"), "hybrid.md"),
       ("reg-seq", "v3s-3s", "sequence 3s drop 0.03", os.path.join(ROOT, "bench", "loss", "raw", "0.03", "v3s-3s"), "loss.md")]
STALL_RE = re.compile(r"^(\S+)\s.*\[reorder\] stall partition=(\d+) (\d+)ms, gap timers shifted vehicles=(\d+)")
GAP_RE = re.compile(r"^(\S+)\s.*\[reorder\] gap (timeout|watermark) (\S+) skip #(\d+)~#(\d+)")


def load(d, cfg):
    p = lambda suffix: os.path.join(d, f"{cfg}{suffix}")
    if not os.path.exists(p("-r1-sim.log")) or not os.path.exists(p("-chunk_log.csv")):
        return None
    v = {"dir": d}
    for line in open(p("-r1-sim.log")):
        if "| reordered + c8" in line:
            row = [c.strip() for c in re.sub(r"^.*?\] [^|]*", "", line).strip().strip("|").split("|")]
            v.update(missing=float(row[3].rstrip("%")), fp=int(row[6]), trip=float(row[9].rstrip("%")))
        m = re.search(r"\[chaos\] dropped (\d+)/", line)
        if m:
            v["dropped"] = int(m.group(1))
    if "missing" not in v:
        return None
    chunks = []
    with open(p("-chunk_log.csv")) as f:
        for c in csv.DictReader(f):
            x = {"vehicle": c["vehicle_id"], "seq": int(c["chunk_seq"]), "partition": int(c["kafka_partition"]),
                 "produced": ts(c["produced_at"]), "processed": ts(c["processed_at"]), "status": c["status"]}
            x["lat"] = ms(x["processed"] - x["produced"])
            chunks.append(x)
    v["chunks"] = chunks
    v["status"] = Counter(c["status"] for c in chunks)
    v["t0"] = min(c["produced"] for c in chunks)
    v["stats"] = json.load(open(p("-r1-stats.json")))["data"] if os.path.exists(p("-r1-stats.json")) else None
    v["events"] = (Counter(tuple(e.get(k) for k in ("vehicleId", "type", "occurredAt", "geofenceId"))
                           for e in json.load(open(p("-r1-events.json")))["data"])
                   if os.path.exists(p("-r1-events.json")) else None)
    v["lag"] = None
    if os.path.exists(p("-r1-group.txt")):
        lags = [int(c[5]) for c in (l.split() for l in open(p("-r1-group.txt")))
                if len(c) >= 6 and c[1] == "telemetry" and c[2].isdigit()]
        v["lag"] = f"{sum(lags)} (파티션 {len(lags)}개)"
    v["bg"] = {}
    if os.path.exists(p("-r1-bg.log")):
        for line in open(p("-r1-bg.log")):
            m = re.match(r"(pause|unpause|stop|stopped|start|started|ready|healthy) (\S+)", line)
            if m:
                v["bg"][m.group(1)] = ts(m.group(2))
    log = os.path.join(d, "logs", f"{cfg}-r1-app.log")
    v["gaps"], v["stalls"], v["tags"] = [], [], Counter()
    src = open(log, errors="replace") if os.path.exists(log) else \
        [l for f in ("-gap_timeout.log", "-gap_watermark.log") if os.path.exists(p(f)) for l in open(p(f))]
    v["has_app_log"] = os.path.exists(log)
    for line in src:
        m = GAP_RE.match(line)
        if m:
            v["gaps"].append({"t": ts(m.group(1)), "reason": m.group(2), "vehicle": m.group(3),
                              "a": int(m.group(4)), "b": int(m.group(5))})
            continue
        m = STALL_RE.match(line)
        if m:
            v["stalls"].append({"t": ts(m.group(1)), "partition": int(m.group(2)), "ms": int(m.group(3)), "shifted": int(m.group(4))})
            continue
        for tag in ("[infra]", "[dedup]", "[retry]"):
            if tag in line and re.match(r"^\S+\s+(WARN|INFO|ERROR)\s", line):
                v["tags"][tag] += 1
    return v


def skipped(v, reason=None):
    return sorted((g["vehicle"], s) for g in v["gaps"] if reason in (None, g["reason"]) for s in range(g["a"], g["b"] + 1))


def nums(xs):
    return ", ".join(f"{a}#{b}" for a, b in sorted(xs, key=lambda k: (int(k[0].split("-")[1]), k[1]))) or "–"


def p99(v):
    return pct(sorted(c["lat"] for c in v["chunks"]), .99)


def top(v):
    c = max(v["chunks"], key=lambda c: c["lat"])
    return f"{c['lat']:,.0f} ({c['vehicle']}#{c['seq']})"


def table(header, rows):
    print("| " + " | ".join(map(str, header)) + " |")
    print("|" + "---|" * len(header))
    for r in rows:
        print("| " + " | ".join(str(x).replace("|", "/") for x in r) + " |")
    print()


def stall_text(v, ref=None):
    """stall 줄: 파티션:ms:shifted, 시각은 ref(장애 끝) 기준 초"""
    if not v["stalls"]:
        return "0"
    parts = [f"p{s['partition']} {s['ms']:,}ms shifted {s['shifted']}" + (f" @{ms(s['t'] - ref) / 1000:+.2f}s" if ref else "")
             for s in sorted(v["stalls"], key=lambda s: (s["t"], s["partition"]))]
    return f"{len(v['stalls'])}: " + "; ".join(parts)


def fault_rows(name, label, v, base, ks, ke):
    fs, fe = v["bg"].get(ks), v["bg"].get(ke)
    prod = sorted(c["lat"] for c in v["chunks"] if fs and fs <= c["produced"] <= fe)
    to, wm = skipped(v, "timeout"), skipped(v, "watermark")
    inv = sum(1 for g in v["gaps"] if g["a"] > g["b"])
    ev = "–" if v["events"] is None or base is None else ("같다" if v["events"] == base["events"] else "다르다")
    return [label, v["status"].get("LATE", 0), f"{len(to)} / {len(wm)}", inv, nums(to), nums(wm),
            stall_text(v, fe), f"{v['missing']:.1f}% / {v['fp']} / {v['trip']:.1f}%", ev,
            f"{len(prod)}: {pct(prod, .5):,.0f} / {prod[-1]:,.0f}" if prod else "–", top(v), f"{p99(v):,.0f}",
            f"{v['stats']['latencyP99Ms']:,.0f}" if v["stats"] else "–", v["lag"] or "–",
            v["tags"]["[infra]"], v["tags"]["[dedup]"], v["tags"]["[retry]"]]


def main():
    base = load(os.path.join(DLQ, "A", "v3h-20s", "base"), "v3h-20s")
    print("## 장애 실행\n")
    print("이벤트 기준 = dlq.md A의 hybrid 20s base (장애·fault 없음, `bench/dlq/raw/A/v3h-20s/base`). "
          "sequence 3s의 장애 없는 실행은 events.json이 없어 같은 기준과 비교했다.\n")
    hdr = ["실행", "LATE", "포기 timeout / watermark", "skip #a~#b (a>b) 줄", "timeout 포기 번호", "watermark 포기 번호",
           "stall 줄 (시각은 장애 끝 기준)", "누락률 / 오탐 / 트립", "이벤트: 기준과", "장애 중 produced 묶음: 지연 중앙 / 최대 ms",
           "최대 지연 ms (묶음)", "p99 ms (chunk_log)", "p99 ms (stats)", "커밋 LAG 합", "[infra]", "[dedup]", "[retry]"]
    compare = {"B1-hyb": ("B1", "dlq.md B1"), "B2-hyb": ("B2c", "dlq.md B2c")}
    loaded = {}
    for name, cfg, title, ks, ke in GROUPS:
        print(f"### {title}\n")
        rows = []
        for r in RUNS:
            v = load(os.path.join(STALL, name, r), cfg)
            if v:
                loaded[(name, r)] = v
                rows.append(fault_rows(name, f"{name} {r}", v, base, ks, ke))
        if name in compare:
            ph, lab = compare[name]
            for r in RUNS:
                v = load(os.path.join(DLQ, ph, "v3h-20s", r), "v3h-20s")
                if v:
                    rows.append(fault_rows(name, f"{lab} {r}", v, base, ks, ke))
        table(hdr, rows)
        timing = []
        for r in RUNS:
            v = loaded.get((name, r))
            if not v:
                continue
            fs, fe = v["bg"][ks], v["bg"][ke]
            to = [g for g in v["gaps"] if g["reason"] == "timeout"]
            first_after = min((c["processed"] for c in v["chunks"] if ms(c["processed"] - fs) > 100), default=None)
            timing.append([f"{name} {r}", f"{ms(fe - fs) / 1000:.2f}",
                           ", ".join(f"{ms(s['t'] - fs) / 1000:+.2f}" for s in sorted(v["stalls"], key=lambda s: s["t"])) or "–",
                           f"{ms(first_after - fs) / 1000:+.2f}" if first_after else "–",
                           f"{min(ms(g['t'] - fe) for g in to) / 1000:+.3f} ~ {max(ms(g['t'] - fe) for g in to) / 1000:+.3f}" if to else "–"])
        table(["실행", "장애 길이 s", "stall 줄 시각 − 장애 시작 (s)", "재개(장애 시작 + 100ms 뒤 첫 processed_at) − 장애 시작 (s)",
               "timeout 포기 시각 − 장애 끝 (s)"], timing)

    print("## 회귀: 장애 없음, drop 0.03\n")
    for name, cfg, title, ref_dir, ref_doc in REG:
        print(f"### {title}\n")
        rows, refs = [], {}
        for src, d0 in ((None, os.path.join(STALL, name)), (ref_doc, ref_dir)):
            for r in RUNS:
                v = load(os.path.join(d0, r), cfg)
                if not v:
                    continue
                if src:
                    refs[r] = v
                else:
                    loaded[(name, r)] = v
                to, wm = skipped(v, "timeout"), skipped(v, "watermark")
                rows.append([f"{src or '이번'} {r}", v.get("dropped", "–"), f"{v['missing']:.1f}% / {v['fp']} / {v['trip']:.1f}%",
                             v["status"].get("LATE", 0), f"{len(to)} / {len(wm)}", f"{p99(v):,.0f}", top(v),
                             f"{v['stats']['latencyP99Ms']:,.0f}" if v["stats"] else "–",
                             stall_text(v) if v["has_app_log"] or v["stalls"] else "(앱 로그 없음)",
                             v["tags"]["[infra]"] if v["has_app_log"] else "–", v["tags"]["[dedup]"] if v["has_app_log"] else "–"])
        table(["실행", "유실", "누락률 / 오탐 / 트립", "LATE", "포기 timeout / watermark", "p99 ms (chunk_log)", "최대 지연 ms (묶음)",
               "p99 ms (stats)", "stall 줄", "[infra]", "[dedup]"], rows)
        same = []
        for r in RUNS:
            v, w = loaded.get((name, r)), refs.get(r)
            if v and w:
                a, b = set(skipped(v)), set(skipped(w))
                la = {(c["vehicle"], c["seq"]) for c in v["chunks"] if c["status"] == "LATE"}
                lb = {(c["vehicle"], c["seq"]) for c in w["chunks"] if c["status"] == "LATE"}
                same.append([r, "같다" if a == b else f"다르다 (이번만 {nums(a - b)}; {ref_doc}만 {nums(b - a)})",
                             "같다" if la == lb else f"다르다 (이번만 {nums(la - lb)}; {ref_doc}만 {nums(lb - la)})"])
        table(["회차", f"포기 번호 집합: 이번 vs {ref_doc} 같은 회차", f"LATE 집합: 이번 vs {ref_doc} 같은 회차"], same)
        for r in RUNS:
            v = loaded.get((name, r))
            if v and v["stalls"]:
                print(f"- {name} {r} stall 줄: " + "; ".join(
                    f"{s['t'].astimezone().strftime('%H:%M:%S.%f')[:-3]} (첫 produced 기준 {ms(s['t'] - v['t0']) / 1000:.1f}s) "
                    f"p{s['partition']} {s['ms']:,}ms shifted {s['shifted']}" for s in v["stalls"]))
        print()


if __name__ == "__main__":
    main()
