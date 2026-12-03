package com.fms.v1.domain.telemetry.service;

import com.fms.common.detect.DetectionResult;
import com.fms.common.detect.EventDetector;
import com.fms.common.detect.VehicleSnapshot;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v1.domain.telemetry.repository.TripEventRepository;
import com.fms.v1.domain.telemetry.repository.VehicleStateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * v1 처리 흐름: 읽기 → 탐지 → 이벤트 저장 → 상태 저장. 락도 순서 검사도 없다.
 *
 * 재현하려는 문제
 *   1. 동시 처리: 같은 차량의 요청 두 개가 같은 직전 상태를 읽고 각자 덮어쓴다 (lost update)
 *   2. 역순 도착: 늦게 온 옛 묶음을 "지금 일어난 일"로 처리한다
 */
@Service
@RequiredArgsConstructor
public class TelemetryService {

    private final EventDetector eventDetector;
    private final VehicleStateRepository vehicleStateRepository;
    private final TripEventRepository tripEventRepository;

    public void receive(TelemetryChunk chunk) {
        VehicleSnapshot previous = vehicleStateRepository.find(chunk.vehicleId())
                .orElseGet(() -> VehicleSnapshot.initial(chunk.vehicleId()));

        DetectionResult result = eventDetector.detect(previous, chunk);

        tripEventRepository.appendAll(result.events());
        vehicleStateRepository.save(result.nextSnapshot());
    }
}
