package com.fms.v3.domain.detection.ordering;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;

public record Pending(TelemetryChunk chunk, ChunkMeta meta) {
}
