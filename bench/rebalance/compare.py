#!/usr/bin/env python3
"""
v3 리밸런스 4c: eager(range, session 45s) ↔ cooperative-sticky(session 10s) 나란히 비교. bench/results/rebalance-coop.md 용 표

사용: python3 bench/rebalance/compare.py [이름=RAW ...]   (저장소 루트 기준. 기본 eager=bench/rebalance/raw coop=bench/rebalance/raw-coop)
  예: python3 bench/rebalance/compare.py eager=bench/rebalance/raw coop=bench/rebalance/raw-coop coop2=bench/rebalance/raw-coop2
로더·정의는 bench/rebalance/analyze.py와 같다. 각 칸은 r1 · r2 · r3
- 중복 합 = [dedup] 줄 합 (인스턴스 합), 재전달 파티션 수 = [dedup] 줄에 나온 파티션 수 (인스턴스 구분 없이)
- 파티션 최장 멈춤 = analyze.py 멈춤 (b)(이벤트 −5~+120s 안 같은 파티션 연속 처리 간격)의 파티션 최댓값
- 전체 처리 최장 멈춤 = analyze.py 전체 처리 멈춤(이벤트 −10~+120s 안 연속 처리 간격 최댓값)
- 재배정 시각 = 이벤트 뒤 0~120s 안 비어 있지 않은 "Adding newly assigned partitions" 줄의 처음~마지막 (이벤트 기준 s, 인스턴스 구분 없이)
- 끝나는 시간 S0 대비 = 기동 → 마지막 처리 − 같은 쪽 S0 3회 중앙값
- drop queues = [reorder] drop queues 줄 수 (인스턴스 합)와 그 파티션
- 커밋 거절 줄 = 앱 로그(logs/app-X.log)의 "Failing OffsetCommit" / "Record in retry" / "[commit] deferred" 줄 수 (인스턴스 합)
- 옮겨진 파티션 멈춤 분해: 옮겨진 파티션 = 멈춤 (b)의 앞 행과 뒤 행의 processed_by가 다른 파티션.
  그 멈춤 (b) 구간 [마지막 처리 x, 첫 처리 y] 안에서
  반납 = 그 파티션이 든 "Revoke/Lost previously assigned partitions"·"[rebalance] revoked/lost" 줄 중 가장 이른 것 (x − 0.5s부터)
  새 할당 = 그 파티션이 든 "Adding newly assigned partitions" 줄 중 y 앞 마지막
  멈춤 = (x → 반납) + (반납 → 새 할당) + (새 할당 → y). 반납 줄이 없으면(KILL의 죽은 인스턴스) x → 새 할당을 한 칸으로 적는다
  cooperative에서 반납은 1라운드, 새 할당은 2라운드 줄이다
"""
import importlib.util, os, statistics, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
spec = importlib.util.spec_from_file_location("rb_an", os.path.join(ROOT, "bench", "rebalance", "analyze.py"))
an = importlib.util.module_from_spec(spec); spec.loader.exec_module(an)
SIDES = [tuple(a.split("=", 1)) for a in sys.argv[1:]] or [("eager", "bench/rebalance/raw"), ("coop", "bench/rebalance/raw-coop")]
RUNS = ("r1", "r2", "r3")


def load_side(raw):
    an.RAW = os.path.join(ROOT, raw)
    out = {}
    for s in an.SCENS:
        for r in RUNS:
            if os.path.isdir(os.path.join(an.RAW, s, r)):
                v = an.load(s, r)
                if v:
                    out[(s, r)] = v
    return out


def reassign(v):
    ts = [t for ls in v["rlog"].values() for t, msg in ls if msg.startswith("assigned ") and msg != "assigned" and msg[9:].strip() and 0 <= t <= 120]
    return f"{min(ts):+.1f}~{max(ts):+.1f}" if ts else "–"


def drops(v):
    ps = [msg.split("partition=")[1].split()[0] for ls in v["rlog"].values() for _, msg in ls if msg.startswith("drop queues")]
    return f"{len(ps)} (p{','.join(sorted(set(ps)))})" if ps else "0"


_logcount = {}


def logcount(v, text):
    key = (v["dir"], text)
    if key not in _logcount:
        n = 0
        for inst in ("app-a", "app-b"):
            f = os.path.join(v["dir"], "logs", f"{inst}.log")
            if os.path.exists(f):
                n += sum(1 for l in open(f, errors="replace") if text in l)
        _logcount[key] = n
    return _logcount[key]


def tps(text):
    return [int(x) for x in text.replace("[", " ").replace("]", " ").replace(",", " ").split() if x.startswith("telemetry-") for x in [x[len("telemetry-"):]] if x.isdigit()]


def moved(v):
    revs, asgs = [], []
    for inst, ls in v["rlog"].items():
        for t, msg in ls:
            for pre in ("revoke ", "lost ", "[rebalance] revoked ", "[rebalance] lost "):
                if msg.startswith(pre):
                    revs += [(t, p, inst) for p in tps(msg[len(pre):])]
            if msg.startswith("assigned "):
                asgs += [(t, p, inst) for p in tps(msg[len("assigned "):])]
    out = []
    for p, x in v["part"].items():
        b = x["b"]
        if not b or b[2] == b[3]:
            continue
        g, x0 = b[0], b[1]
        y0 = x0 + g
        rv = [t for t, q, _ in revs if q == p and x0 - 0.5 <= t <= y0]
        ag = [t for t, q, _ in asgs if q == p and x0 <= t <= y0]
        r = min(rv) if rv else None
        a = max(ag) if ag else None
        out.append({"p": p, "g": g, "x": x0, "y": y0, "rev": r, "asg": a, "from": b[2], "to": b[3]})
    return out


def seg(m):
    if m["asg"] is None:
        return "새 할당 줄 없음"
    if m["rev"] is None:
        return f"– / {m['asg'] - m['x']:.2f} (마지막 처리 → 새 할당) / {m['y'] - m['asg']:.2f}"
    return f"{m['rev'] - m['x']:.2f} / {m['asg'] - m['rev']:.2f} / {m['y'] - m['asg']:.2f}"


def moved_table(data):
    print("### 옮겨진 파티션 멈춤 분해 (이벤트 기준 s)\n")
    print("칸: 마지막 처리 → 반납 / 반납 → 새 할당 / 새 할당 → 첫 처리 (s)\n")
    print("| 시나리오 | 쪽 | 회차 | 옮겨진 파티션 (처리 인스턴스) | 최장 파티션 · 멈춤 s (x → y) | 최장 파티션 분해 | 반납 시각 · 새 할당 시각 | 옮겨진 파티션 전부: 멈춤 s = 분해 |")
    print("|---|---|---|---|---|---|---|---|")
    for s in an.SCENS:
        if s == "S0":
            continue
        for name, _ in SIDES:
            for r in RUNS:
                v = data[name].get((s, r))
                if not v:
                    continue
                ms = moved(v)
                if not ms:
                    print(f"| {s} | {name} | {r} | 없음 | – | – | – | – |")
                    continue
                top = max(ms, key=lambda m: m["g"])
                who = ", ".join(f"p{m['p']} ({m['from'][-1]}→{m['to'][-1]})" for m in ms)
                ra = (f"{top['rev']:+.2f}" if top["rev"] is not None else "–") + " · " + (f"{top['asg']:+.2f}" if top["asg"] is not None else "–")
                allm = "; ".join(f"p{m['p']} {m['g']:.2f} = {seg(m)}" for m in ms)
                print(f"| {s} | {name} | {r} | {who} | p{top['p']} · {top['g']:.2f} ({top['x']:+.2f} → {top['y']:+.2f}) | {seg(top)} | {ra} | {allm} |")
    print()


def main():
    data = {name: load_side(raw) for name, raw in SIDES}
    s0med = {name: statistics.median([v["last"] - v["start"] for (s, _), v in d.items() if s == "S0"]) for name, d in data.items()}
    cols = [
        ("[dedup] 줄 합 / 재전달 파티션 수", lambda v: f"{v['tsum']('[dedup]'):,} / {len({p for (_, p) in v['dedup_loc']})}"),
        ("파티션 최장 멈춤 s", lambda v: f"{max(p['b'][0] for p in v['part'].values() if p['b']):.2f}"),
        ("전체 처리 최장 멈춤 s", lambda v: f"{v['halt'][0]:.2f}" if v["halt"] else "–"),
        ("재배정 시각 (이벤트 기준 s)", reassign),
        ("기동 → 마지막 처리 s", lambda v: f"{v['last'] - v['start']:.1f}"),
        ("S0 중앙값 대비 s", None),
        ("drop queues 줄 (파티션)", drops),
        ("누락/중복/순서 · 오탐 · 트립", lambda v: f"{v['res']['missing']}/{v['res']['dup']}/{v['res']['order']}, {v['res']['fp']}, {v['res']['trip']}"),
        ("LATE", lambda v: str(v["status"].get("LATE", 0))),
        ("gap timeout 줄", lambda v: str(v["tsum"]("[reorder] gap timeout"))),
        ("[reorder] rebalance 줄", lambda v: str(sum(len(x) for x in v.get("rb", {}).values()))),
        ("커밋 거절 줄: Failing OffsetCommit / Record in retry / [commit] deferred", lambda v: f"{logcount(v, 'Failing OffsetCommit')}/{logcount(v, 'Record in retry')}/{logcount(v, '[commit] deferred')}"),
    ]
    print("S0 중앙값: " + ", ".join(f"{name} {s0med[name]:.1f}s" for name, _ in SIDES) + "\n")
    for title, f in cols:
        print(f"### {title}\n")
        print("| 시나리오 | " + " | ".join(f"{name} r1 · r2 · r3" for name, _ in SIDES) + " |")
        print("|---|" + "---|" * len(SIDES))
        for s in an.SCENS:
            cells = []
            for name, _ in SIDES:
                vs = [data[name].get((s, r)) for r in RUNS]
                if f is None:
                    g = lambda v: f"{v['last'] - v['start'] - s0med[name]:+.1f}"
                else:
                    g = f
                cells.append(" · ".join(g(v) if v else "–" for v in vs))
            print(f"| {s} | " + " | ".join(cells) + " |")
        print()
    moved_table(data)


if __name__ == "__main__":
    main()
