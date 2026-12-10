#!/usr/bin/env python3
"""포화 처리량 측정 중 자원·LAG 샘플러. drain.sh가 비우기 단계 동안 띄운다.

사용: python3 bench/saturation/sample.py {출력 폴더} {pid 파일} {멈춤 파일}
  - docker.csv: t,name,cpu_pct,mem_mib   (`docker stats` 스트림, 약 1초 간격. fms-postgres, fms-kafka)
  - java.csv:   t,label,pid,cpu_pct,rss_kib,ps_pcpu   (1초 간격 ps. cpu_pct = 누적 CPU 시간 증가 / 벽시계 증가 × 100,
                ps_pcpu = ps의 %cpu(macOS는 감쇠 평균))
  - lag.csv:    t,lag_sum,partitions   (5초 간격 kafka-consumer-groups --describe --group v3-event, telemetry만)
  - pg_tables.csv: t,relname,n_live_tup,n_dead_tup,last_autoanalyze,last_autovacuum,autoanalyze_count,autovacuum_count,seq_scan,idx_scan,relpages,reltuples
                (5초 간격 pg_stat_user_tables, 스키마 v3)
  - pg_activity.csv: t,state,wait_event_type,wait_event,count   (5초 간격 pg_stat_activity, datname=fms, 이 조회 자신 제외)
  pid 파일: 줄마다 "{라벨} {pid}" (drain.sh가 앱을 띄우며 적는다). 멈춤 파일이 생기면 끝낸다.
t는 epoch 초(소수 3자리).
"""
import os, re, subprocess, sys, threading, time

out, pid_file, stop_file = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(out, exist_ok=True)
stop = threading.Event()
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def mib(s):
    m = re.match(r"([\d.]+)\s*([KMG]i?B|B)", s.strip())
    if not m:
        return ""
    v, u = float(m.group(1)), m.group(2)
    return f"{v * {'B': 1 / 2**20, 'KiB': 1 / 1024, 'KB': 1 / 1024, 'MiB': 1, 'MB': 1, 'GiB': 1024, 'GB': 1024}[u]:.1f}"


def docker_stats():
    with open(os.path.join(out, "docker.csv"), "w") as f:
        f.write("t,name,cpu_pct,mem_mib\n")
        p = subprocess.Popen(["docker", "stats", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}",
                              "fms-postgres", "fms-kafka"], stdout=subprocess.PIPE, text=True)
        for line in p.stdout:
            if stop.is_set():
                break
            line = ANSI.sub("", line).strip()
            parts = line.split("\t")
            if len(parts) != 3 or not parts[1].endswith("%"):
                continue
            f.write(f"{time.time():.3f},{parts[0]},{parts[1].rstrip('%')},{mib(parts[2].split('/')[0])}\n")
            f.flush()
        p.terminate()


def cputime(s):
    # ps time: [[dd-]hh:]mm:ss.cc
    s = s.strip()
    days = 0
    if "-" in s:
        d, s = s.split("-", 1)
        days = int(d)
    parts = [float(x) for x in s.split(":")]
    sec = 0.0
    for x in parts:
        sec = sec * 60 + x
    return days * 86400 + sec


def java_ps():
    prev = {}
    with open(os.path.join(out, "java.csv"), "w") as f:
        f.write("t,label,pid,cpu_pct,rss_kib,ps_pcpu\n")
        while not stop.is_set():
            pids = {}
            if os.path.exists(pid_file):
                for line in open(pid_file):
                    if line.strip():
                        label, pid = line.split()
                        pids[pid] = label
            if pids:
                r = subprocess.run(["ps", "-o", "pid=,time=,rss=,%cpu=", "-p", ",".join(pids)], capture_output=True, text=True)
                now = time.time()
                for line in r.stdout.splitlines():
                    c = line.split()
                    if len(c) < 4 or c[0] not in pids:
                        continue
                    ct = cputime(c[1])
                    pct = ""
                    if c[0] in prev:
                        t0, ct0 = prev[c[0]]
                        pct = f"{(ct - ct0) / (now - t0) * 100:.1f}"
                    prev[c[0]] = (now, ct)
                    f.write(f"{now:.3f},{pids[c[0]]},{c[0]},{pct},{c[2]},{c[3]}\n")
                f.flush()
            stop.wait(1.0)


def lag():
    with open(os.path.join(out, "lag.csv"), "w") as f:
        f.write("t,lag_sum,partitions\n")
        while not stop.is_set():
            t = time.time()
            r = subprocess.run(["docker", "exec", "fms-kafka", "kafka-consumer-groups", "--bootstrap-server", "localhost:9092",
                                "--describe", "--group", "v3-event"], capture_output=True, text=True)
            total, n = 0, 0
            for line in r.stdout.splitlines():
                c = line.split()
                if len(c) >= 6 and c[1] == "telemetry" and c[2].isdigit() and c[5].isdigit():
                    total += int(c[5]); n += 1
            f.write(f"{t:.3f},{total if n else ''},{n}\n")
            f.flush()
            stop.wait(max(0.0, 5.0 - (time.time() - t)))


PG_TABLES = ("select s.relname, s.n_live_tup, s.n_dead_tup, coalesce(s.last_autoanalyze::text,''), coalesce(s.last_autovacuum::text,''), "
             "s.autoanalyze_count, s.autovacuum_count, coalesce(s.seq_scan,0), coalesce(s.idx_scan,0), c.relpages, c.reltuples "
             "from pg_stat_user_tables s join pg_class c on c.oid = s.relid where s.schemaname = 'v3' order by s.relname")
PG_ACTIVITY = ("select coalesce(state,''), coalesce(wait_event_type,''), coalesce(wait_event,''), count(*) from pg_stat_activity "
               "where datname = 'fms' and pid <> pg_backend_pid() group by 1, 2, 3 order by 1, 2, 3")


def psql(sql):
    r = subprocess.run(["docker", "exec", "fms-postgres", "psql", "-U", "root", "-d", "fms", "-At", "-F", "\t", "-c", sql],
                       capture_output=True, text=True)
    return [l.split("\t") for l in r.stdout.splitlines() if l]


def pg_stats():
    with open(os.path.join(out, "pg_tables.csv"), "w") as ft, open(os.path.join(out, "pg_activity.csv"), "w") as fa:
        ft.write("t,relname,n_live_tup,n_dead_tup,last_autoanalyze,last_autovacuum,autoanalyze_count,autovacuum_count,seq_scan,idx_scan,relpages,reltuples\n")
        fa.write("t,state,wait_event_type,wait_event,count\n")
        while not stop.is_set():
            t = time.time()
            for row in psql(PG_TABLES):
                ft.write(f"{t:.3f}," + ",".join(row) + "\n")
            for row in psql(PG_ACTIVITY):
                fa.write(f"{t:.3f}," + ",".join(row) + "\n")
            ft.flush(); fa.flush()
            stop.wait(max(0.0, 5.0 - (time.time() - t)))


threads = [threading.Thread(target=fn, daemon=True) for fn in (docker_stats, java_ps, lag, pg_stats)]
for th in threads:
    th.start()
while not os.path.exists(stop_file):
    time.sleep(0.5)
stop.set()
time.sleep(1.5)
