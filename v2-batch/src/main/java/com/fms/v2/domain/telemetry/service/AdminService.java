package com.fms.v2.domain.telemetry.service;

import com.fms.common.trip.TripEvent;
import com.fms.v2.domain.detection.entity.TripEventRecord;
import com.fms.v2.domain.detection.repository.TripEventRecordRepository;
import com.fms.v2.domain.detection.repository.VehicleStateRecordRepository;
import com.fms.v2.domain.detection.service.BatchResult;
import com.fms.v2.domain.detection.service.DetectionService;
import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import com.fms.v2.global.enums.ChunkStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * 실험용 관리 기능: 초기화.
 * 배치 탐지 단계에서 탐지 결과 조회(events)와 남은 묶음 처리(flush)를 추가한다.
 */
@Service
@RequiredArgsConstructor
public class AdminService {

    private final TelemetryChunkRecordRepository chunkRepository;
    private final VehicleStateRecordRepository stateRepository;
    private final TripEventRecordRepository eventRepository;
    private final DetectionService detectionService;

    @Transactional(readOnly = true)
    public List<TripEvent> events() {
        return eventRepository.findAllByOrderByIdAsc().stream()
                .map(TripEventRecord::toTripEvent)
                .toList();
    }

    // 재생이 끝난 뒤 남은 대기 묶음을 모두 처리한다.
    public BatchResult flush() {
        return detectionService.runOnce(detectionService.FLUSH_WATERMARK);
    }

    public record Stats(Map<ChunkStatus, Long> counts, Double latencyP50Ms, Double latencyP99Ms) {
    }

    @Transactional(readOnly = true)
    public Stats stats() {
        Map<ChunkStatus, Long> counts = new EnumMap<>(ChunkStatus.class);
        for (ChunkStatus status : ChunkStatus.values()) {
            counts.put(status, chunkRepository.countByStatus(status));
        }
        TelemetryChunkRecordRepository.LatencyStats latency = chunkRepository.findProcessingLatency();
        return new Stats(counts, latency.getP50(), latency.getP99());
    }

    @Transactional
    public void reset() {
        chunkRepository.truncate();
        stateRepository.truncate();
        eventRepository.truncate();
    }
}
