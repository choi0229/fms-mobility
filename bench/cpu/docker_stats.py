#!/usr/bin/env python3
"""컨테이너 CPU%·메모리를 1초 해상도로 CSV에 남긴다. (run.sh가 백그라운드로 띄우고 끝나면 종료시킨다)

사용: python3 docker_stats.py <out.csv> fms-postgres fms-kafka
- docker stats 스트리밍 출력은 ~0.5초마다 같은 값을 다시 그리므로, (초, 컨테이너)마다 마지막 값 하나만 쓴다.
- 첫 화면은 이전 표본 없이 계산된 값이라 버린다.
- CPU%는 docker 기준(100% = 코어 1개, Docker Desktop VM의 코어 수가 상한)
"""
import csv, re, signal, subprocess, sys, time


def _stop(*_):
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, _stop)

out, names = sys.argv[1], sys.argv[2:]
ansi = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
proc = subprocess.Popen(["docker", "stats", "--format", "{{.Name}},{{.CPUPerc}},{{.MemUsage}}", *names],
                        stdout=subprocess.PIPE, text=True, bufsize=1)
seen_frames = 0
last = {}   # (sec, name) -> row
written = set()
with open(out, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["epoch", "container", "cpu_pct", "mem_mib"])
    try:
        for raw in proc.stdout:
            if "\x1b[H" in raw:
                seen_frames += 1
            line = ansi.sub("", raw).strip()
            if not line or seen_frames <= 2:   # 첫 1초(2화면) 버림
                continue
            name, cpu, mem = line.split(",", 2)
            sec = int(time.time())
            mem_used = mem.split("/")[0].strip()
            num = float(re.match(r"[\d.]+", mem_used).group())
            mib = num * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "B": 1 / 1048576}[re.search(r"[A-Za-z]+", mem_used).group()]
            last[(sec, name)] = [sec, name, cpu.rstrip("%"), f"{mib:.1f}"]
            # 지난 초의 값을 확정해서 쓴다
            for key in [k for k in last if k[0] < sec and k not in written]:
                w.writerow(last.pop(key)); written.add(key)
            f.flush()
    except KeyboardInterrupt:
        pass
    finally:
        for key, row in sorted(last.items()):
            if key not in written:
                w.writerow(row)
        proc.terminate()
