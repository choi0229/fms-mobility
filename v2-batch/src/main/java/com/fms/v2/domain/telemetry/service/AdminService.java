package com.fms.v2.domain.telemetry.service;

import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 실험용 관리 기능: 초기화.
 * 배치 탐지 단계에서 탐지 결과 조회(events)와 남은 묶음 처리(flush)를 추가한다.
 */
@Service
@RequiredArgsConstructor
public class AdminService {

    private final TelemetryChunkRecordRepository chunkRepository;

    @Transactional
    public void reset() {
        chunkRepository.truncate();
    }
}
