package com.fms.simulator.emitter;

import com.fms.common.telemetry.TelemetryChunk;

/** 재생기가 묶음을 파이프라인으로 보내는 방법. v1·v2는 HTTP, v3는 Kafka. */
public interface Emitter {

    void emit(TelemetryChunk chunk);
}
