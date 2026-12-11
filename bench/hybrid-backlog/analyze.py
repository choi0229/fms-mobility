#!/usr/bin/env python3
"""hybrid gap-timeout 변경(워터마크 마지막 전진 뒤부터 셈)의 회귀 비교. bench/hybrid-backlog/run.sh 결과 → 마크다운

사용: python3 bench/hybrid-backlog/analyze.py  (RAW: 입력 위치, 저장소 루트 기준, 기본 bench/hybrid-backlog/raw)
비교: reg-hyb ↔ bench/hybrid/raw/0.03/v3h-20s/r{n} (hybrid.md), B2-hyb ↔ bench/stall/raw/B2-hyb/r{n} (stall.md)
로더·정의는 bench/stall/analyze.py와 같다
"""
import importlib.util, os

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
spec = importlib.util.spec_from_file_location("stall_an", os.path.join(ROOT, "bench", "stall", "analyze.py"))
st = importlib.util.module_from_spec(spec); spec.loader.exec_module(st)
HERE = os.path.join(ROOT, os.environ.get("RAW", "bench/hybrid-backlog/raw"))


def row(label, v):
    to, wm = st.skipped(v, "timeout"), st.skipped(v, "watermark")
    late = sorted((c["vehicle"], c["seq"]) for c in v["chunks"] if c["status"] == "LATE")
    return [label, f"{v['missing']:.1f}% / {v['fp']} / {v['trip']:.1f}%", len(late), f"{len(to)} / {len(wm)}",
            st.top(v), f"{st.p99(v):,.0f}", len(v["stalls"]), v["tags"]["[infra]"], v["tags"]["[dedup]"]], set(to), set(wm), set(late)


def main():
    hdr = ["실행", "누락률 / 오탐 / 트립", "LATE", "포기 timeout / watermark", "최대 지연 ms (묶음)", "p99 ms (chunk_log)",
           "stall 줄", "[infra]", "[dedup]"]
    for title, name, ref_dir, ref_doc, runs in (
            ("hybrid 20s drop 0.03 (장애 없음)", "reg-hyb", os.path.join(ROOT, "bench", "hybrid", "raw", "0.03", "v3h-20s"), "hybrid.md", ("r1", "r2", "r3")),
            ("B2 hybrid 20s (stop → 5초 뒤 start)", "B2-hyb", os.path.join(ROOT, "bench", "stall", "raw", "B2-hyb"), "stall.md", ("r1", "r2", "r3"))):
        print(f"### {title}\n")
        rows, mine, refs = [], {}, {}
        for r in runs:
            v = st.load(os.path.join(HERE, name, r), "v3h-20s")
            if v:
                x = row(f"이번 {r}", v); rows.append(x[0]); mine[r] = x
        for r in runs:
            v = st.load(os.path.join(ref_dir, r), "v3h-20s")
            if v:
                x = row(f"{ref_doc} {r}", v); rows.append(x[0]); refs[r] = x
        st.table(hdr, rows)
        cmp_rows = []
        base = refs.get("r1")
        for r, x in mine.items():
            y = refs.get(r) or base
            lab = f"{ref_doc} {r if r in refs else 'r1'}"
            diff = lambda a, b: "같다" if a == b else f"다르다 (이번만 {st.nums(a - b)}; {lab}만 {st.nums(b - a)})"
            cmp_rows.append([r, lab, diff(x[1], y[1]), diff(x[2], y[2]), diff(x[3], y[3])])
        st.table(["이번", "비교 대상", "timeout 포기 번호", "watermark 포기 번호", "LATE 번호"], cmp_rows)


if __name__ == "__main__":
    main()
