package com.fms.common.detect;

import com.fms.common.telemetry.TelemetryChunk;

/**
 * 시동 OFF → ON 이면 TRIP_START, ON → OFF 이면 TRIP_END.
 *
 * TODO(직접 구현):
 *  - chunk.states()를 recordedAt 순으로 훑으며 직전 상태와 비교
 *  - 묶음 안에서 ON/OFF가 여러 번 바뀌면 이벤트도 여러 개
 *  - 이미 처리한 묶음(chunkSeq <= previous.lastChunkSeq())이 다시 오면? → v1에서는 일부러 처리하지 않고 문제를 재현한다
 */
public class IgnitionDetector implements EventDetector {

    @Override
    public DetectionResult detect(VehicleSnapshot previous, TelemetryChunk chunk) {
        throw new UnsupportedOperationException("TODO: 시동 이벤트 탐지");
    }
}
