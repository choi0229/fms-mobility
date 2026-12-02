package com.fms.simulator.scenario;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.trip.TripEvent;

import java.util.List;

/**
 * 생성 결과. 파일로는 두 개로 저장한다.
 *   - telemetry.jsonl    : TelemetryChunk 한 줄씩 (재생기 입력)
 *   - ground-truth.jsonl : TripEvent 한 줄씩 (SequenceVerifier 정답)
 */
public record GoldenDataset(
        GoldenManifest manifest,
        List<TelemetryChunk> chunks,
        List<TripEvent> groundTruth
) {
}
