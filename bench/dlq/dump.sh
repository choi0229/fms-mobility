#!/usr/bin/env bash
# 실행 하나가 끝난 뒤(run.sh 다음, 다음 reset 전): chunk_log·앱 로그(bench/tail/dump.sh), vehicle_hold, DLQ 메시지.
# DLQ 토픽은 reset으로 비워지지 않으므로 실행 전 끝 오프셋(sweep.sh가 {이름}-dlq_before.txt로 저장)부터 지금 끝까지를 읽는다.
# 사용: RAW_DIR=… bench/dlq/dump.sh v3h-20s
set -euo pipefail
NAME=${1:?e.g. v3h-20s}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); RAW=${RAW_DIR:?RAW_DIR}
"$ROOT/bench/tail/dump.sh" "$NAME"
docker exec fms-postgres psql -U root -d fms -c "\copy (SELECT vehicle_id, chunk_seq, reason, held_at FROM v3.vehicle_hold ORDER BY vehicle_id) TO STDOUT WITH CSV HEADER" > "$RAW/$NAME-vehicle_hold.csv"
L=$RAW/logs/$NAME-r1-app.log
for tag in '[infra]' '[retry]' '[dlq]' '[conflict]' '[dedup]'; do
  f=$(echo "$tag" | tr -d '[]'); grep -F "$tag" "$L" > "$RAW/$NAME-$f.log" || true
done
grep -E '^[^ ]+ +(WARN|ERROR) ' "$L" > "$RAW/$NAME-warn_error.log" || true
"$ROOT/bench/dlq/offsets.sh" > "$RAW/$NAME-dlq_after.txt"
: > "$RAW/$NAME-dlq_messages.txt"
while IFS=: read -r _ p end; do
  start=$(awk -F: -v p="$p" '$2==p {print $3}' "$RAW/$NAME-dlq_before.txt"); start=${start:-0}
  n=$((end - start))
  if [ "$n" -gt 0 ]; then
    docker exec fms-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic telemetry.dlq \
      --partition "$p" --offset "$start" --max-messages "$n" --timeout-ms 15000 \
      --property print.partition=true --property print.offset=true --property print.headers=true \
      --property print.key=true --property print.value=false >> "$RAW/$NAME-dlq_messages.txt" 2>/dev/null || true
  fi
done < "$RAW/$NAME-dlq_after.txt"
echo "$NAME: vehicle_hold $(($(wc -l < "$RAW/$NAME-vehicle_hold.csv") - 1)), dlq $(wc -l < "$RAW/$NAME-dlq_messages.txt" | tr -d ' ') messages, infra $(wc -l < "$RAW/$NAME-infra.log" | tr -d ' ') lines"
