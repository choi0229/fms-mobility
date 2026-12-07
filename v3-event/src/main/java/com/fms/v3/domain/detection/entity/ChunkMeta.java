package com.fms.v3.domain.detection.entity;

import java.time.Instant;

// Kafka 레코드에서 꺼낸 위치·시각 정보. 처리 로직이 Kafka 타입에 의존하지 않게 분리한다.
public record ChunkMeta(int partition, long offset, Instant producedAt) {
}
