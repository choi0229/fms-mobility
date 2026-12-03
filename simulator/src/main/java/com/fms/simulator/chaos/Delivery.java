package com.fms.simulator.chaos;

import com.fms.common.telemetry.TelemetryChunk;

import java.time.Instant;

// 묶음 하나와 그 묶음이 파이르라인에 도착할 시각(시나리오 시각 기준)
public record Delivery(
        TelemetryChunk chunk,
        Instant deliverAt
) {
}
