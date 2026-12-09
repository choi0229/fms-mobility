#!/usr/bin/env bash
# run.sh의 POST_SIM_CMD: 시뮬레이터가 끝난 뒤 앱을 끄기 전에 탐지 이벤트·stats·컨슈머 그룹 위치를 저장한다.
# run.sh가 NAME·RAW·PORT를 넘긴다.
set -euo pipefail
sleep 3   # 마지막 커밋 (파티션 idle-timeout 1.5s 뒤 commitNow)
curl -sf "localhost:$PORT/admin/events" > "$RAW/$NAME-events.json"
curl -sf "localhost:$PORT/admin/stats" > "$RAW/$NAME-stats.json"
docker exec fms-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group v3-event > "$RAW/$NAME-group.txt" 2>&1 || true
