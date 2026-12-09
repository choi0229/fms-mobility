#!/usr/bin/env bash
# telemetry.dlq 파티션별 끝 오프셋 (topic:partition:offset). 토픽이 아직 없으면 빈 출력
docker exec fms-kafka kafka-get-offsets --bootstrap-server localhost:9092 --topic telemetry.dlq 2>/dev/null | grep '^telemetry.dlq:' || true
