package com.fms.v3.domain.detection.entity;

import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.telemetry.VehicleState;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Kafka 레코드에서 꺼낸 위치·시각 정보. 처리 로직이 Kafka 타입에 의존하지 않게 분리한다.
 *
 * @param firstRecordedAt 묶음 안 데이터의 가장 이른 발생 시각 (정렬 기준, 늦은 판정 기준)
 * @param lastRecordedAt  묶음 안 데이터의 가장 늦은 발생 시각 (워터마크 기준)
 */
public record ChunkMeta(int partition, long offset, Instant producedAt, Instant firstRecordedAt, Instant lastRecordedAt) {

    // v2 IngestService와 같은 방식: points와 states의 recordedAt 최솟값·최댓값
    public static ChunkMeta of(int partition, long offset, Instant producedAt, TelemetryChunk chunk) {
        List<Instant> times = Stream.concat(
                chunk.points().stream().map(GpsPoint::recordedAt),
                chunk.states().stream().map(VehicleState::recordedAt)
        ).toList();
        // 빈 묶음은 보낸 시각으로 대신한다. 예외를 던지면 같은 레코드를 계속 재시도하게 된다.
        Instant first = times.stream().min(Comparator.naturalOrder()).orElse(chunk.sentAt());
        Instant last = times.stream().max(Comparator.naturalOrder()).orElse(chunk.sentAt());
        return new ChunkMeta(partition, offset, producedAt, first, last);
    }
}
