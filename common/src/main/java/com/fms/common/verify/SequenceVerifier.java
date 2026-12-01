package com.fms.common.verify;

import com.fms.common.trip.TripEvent;

import java.util.List;

/**
 * 모든 실험의 공통 채점기. 시뮬레이터가 기록한 정답(expected)과 파이프라인이 발행한 결과(actual)를 비교한다.
 *
 * TODO(직접 설계·구현):
 *  - 두 이벤트가 "같다"의 기준: vehicleId + type + geofenceId 는 당연하고, occurredAt은 정확히 같아야 할까, 허용 오차를 둘까?
 *  - ground truth 파일 형식(JSONL 한 줄 = TripEvent 하나?)을 정하고 simulator와 맞춘다
 *  - 순서 오류는 차량별로 따로 센다
 */
public class SequenceVerifier {

    public VerificationResult verify(List<TripEvent> expected, List<TripEvent> actual) {
        throw new UnsupportedOperationException("TODO: 정답 비교 채점");
    }
}
