#!/usr/bin/env python3
"""송신 능력: offsets.csv(끝 오프셋 합, 약 1초 간격)에서 재생 구간(replay_start~replay_end)의 실제 송신 묶음/s.
- 재생 구간 = 오프셋이 처음 늘어난 표본 ~ 마지막으로 늘어난 표본. 그 길이의 앞뒤 10%를 뺀 가운데 80%에서
  표본 사이 증가 / 시간 차의 평균(= 가운데 구간 전체 증가 / 시간)과 최소.
  python3 bench/sustained/send_capacity.py {x12 폴더…}
"""
import csv, os, sys

V5000_RATE = 161894 / 822.0
for d in sys.argv[1:]:
    m = dict(l.strip().split("=", 1) for l in open(os.path.join(d, "meta.txt")) if "=" in l)
    sp = float(m["speed"])
    rows = [(float(r["t"]), int(r["offset_sum"])) for r in csv.DictReader(open(os.path.join(d, "offsets.csv")))]
    base = rows[0][1]
    inc = [i for i in range(1, len(rows)) if rows[i][1] > rows[i - 1][1]]
    a, b = rows[inc[0] - 1][0], rows[inc[-1]][0]
    lo, hi = a + 0.1 * (b - a), b - 0.1 * (b - a)
    mid = [r for r in rows if lo <= r[0] <= hi]
    rates = [(y[1] - x[1]) / (y[0] - x[0]) for x, y in zip(mid, mid[1:])]
    avg = (mid[-1][1] - mid[0][1]) / (mid[-1][0] - mid[0][0])
    tgt = V5000_RATE * sp
    print(f"| x{m['speed']} | {tgt:,.0f} | {rows[-1][1] - base:,} | {b - a:.1f} | {avg:,.0f} ({avg / tgt * 100:.1f}%) | {min(rates):,.0f} ({min(rates) / tgt * 100:.1f}%) | {max(rates):,.0f} | {len(rates)} | {m.get('replay_line', '')} |")
