#!/usr/bin/env python3
"""Prometheus에서 앱 지표를 1초 간격으로 꺼내 CSV로 쓴다. (run.sh가 회차마다 호출)

사용: python3 export_prom.py <job> <start_epoch> <end_epoch> <out.csv>
- cpu  : process_cpu_usage            (0~1, 호스트 전체 코어 대비. JVM 프로세스 하나)
- heap : sum(jvm_memory_used_bytes{area="heap"})  (힙 풀 합계, bytes)
"""
import csv, json, sys, urllib.parse, urllib.request

PROM = "http://localhost:9090"
job, start, end, out = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
queries = {
    "cpu": f'process_cpu_usage{{job="{job}"}}',
    "heap_bytes": f'sum(jvm_memory_used_bytes{{job="{job}",area="heap"}})',
}
series = {}
for col, q in queries.items():
    url = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode({"query": q, "start": start, "end": end, "step": "1s"})
    result = json.load(urllib.request.urlopen(url))["data"]["result"]
    if len(result) != 1:
        sys.exit(f"{col}: expected 1 series, got {len(result)}")
    series[col] = {int(float(t)): v for t, v in result[0]["values"]}

with open(out, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["epoch", *queries])
    for t in sorted(set().union(*series.values())):
        w.writerow([t, *(series[c].get(t, "") for c in queries)])
