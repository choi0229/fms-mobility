#!/usr/bin/env bash
# 4b 준비: 송신 능력. 앱을 모두 끈 채 v5000을 --speed={배속}으로 쌓으면서 telemetry 끝 오프셋 합을 약 1초마다 기록.
#   (kafka-get-offsets 1회 ≈ 0.9s. 기록 시각 = 호출 시작·끝의 가운데)
#   쌓은 뒤 컨슈머 그룹 v3-event를 latest로 리셋하고 LAG 0 확인.
# 사용: bench/sustained/send_capacity.sh {배속...}   결과: bench/sustained/raw/send-capacity/x{배속}/
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SIM=$ROOT/simulator/build/libs/simulator-0.0.1-SNAPSHOT.jar
for p in 8081 8082 8083 8084; do lsof -nP -iTCP:$p -sTCP:LISTEN >/dev/null 2>&1 && { echo "port $p in use" >&2; exit 1; }; done
for SPEED in "$@"; do
  DIR=$ROOT/bench/sustained/raw/send-capacity/x$SPEED; rm -rf "$DIR"; mkdir -p "$DIR"
  rm -f "$DIR/.stop"
  python3 - "$DIR" <<'PY' &
import subprocess, sys, time, os
d = sys.argv[1]
with open(os.path.join(d, "offsets.csv"), "w") as f:
    f.write("t,offset_sum\n")
    while not os.path.exists(os.path.join(d, ".stop")):
        a = time.time()
        out = subprocess.run(["docker", "exec", "fms-kafka", "kafka-get-offsets", "--bootstrap-server", "localhost:9092", "--topic", "telemetry"],
                             capture_output=True, text=True).stdout
        b = time.time()
        s = sum(int(l.rsplit(":", 1)[1]) for l in out.splitlines() if l.count(":") == 2)
        f.write(f"{(a + b) / 2:.3f},{s}\n"); f.flush()
        time.sleep(max(0.0, 1.0 - (time.time() - a)))
PY
  SP=$!
  sleep 3
  T0=$(python3 -c 'import time; print(f"{time.time():.3f}")')
  (cd "$ROOT/simulator" && java -jar "$SIM" --mode=replay --in=data/golden/seed42-v5000 --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=$SPEED) > "$DIR/replay.log" 2>&1
  T1=$(python3 -c 'import time; print(f"{time.time():.3f}")')
  sleep 3; touch "$DIR/.stop"; wait $SP
  { echo "speed=$SPEED"; echo "replay_start=$T0"; echo "replay_end=$T1"; grep -F '[replay]' "$DIR/replay.log" | sed 's/.*\[replay\]/replay_line=[replay]/'; } > "$DIR/meta.txt"
  docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group v3-event --topic telemetry --reset-offsets --to-latest --execute > "$DIR/reset.txt" 2>&1
  L=$(docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group v3-event 2>/dev/null | awk '$2=="telemetry"{s+=$6} END{print s+0}')
  echo "lag_after_reset=$L" >> "$DIR/meta.txt"
  echo "[$(date +%T)] x$SPEED $(grep replay_line "$DIR/meta.txt") lag_after_reset=$L"
done
