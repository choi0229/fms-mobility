package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;

/**
 * 도착한 청크를 언제, 어떤 순서로 처리할지 정한다.
 * 컨슈머 스레드에서 호출된다. 한 파티션은 한 스레드만 호출하므로 파티션 단위 상태는 동기화가 필요 없다.
 */
public interface OrderingStrategy {

    void onChunk(TelemetryChunk chunk, ChunkMeta meta);
}
