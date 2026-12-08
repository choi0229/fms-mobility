package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.service.ChunkHandler;
import com.fms.v3.domain.detection.service.LatePolicy;
import lombok.RequiredArgsConstructor;

/**
 * v3-A: 도착 순서대로 즉시 처리한다. 순서는 파티션(차량 key)이 보장하는 범위까지만 지켜진다.
 */
@RequiredArgsConstructor
public class NoReorderStrategy implements OrderingStrategy{

    private final ChunkHandler handler;
    private final OffsetTracker offsetTracker;

    @Override
    public void onChunk(TelemetryChunk chunk, ChunkMeta meta) {
        handler.handle(chunk, meta, LatePolicy.PROCESS);
        offsetTracker.completed(meta.partition(), meta.offset());
    }
}
