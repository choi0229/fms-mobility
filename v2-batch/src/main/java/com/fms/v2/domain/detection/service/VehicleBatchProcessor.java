package com.fms.v2.domain.detection.service;

import com.fms.common.detect.DetectionResult;
import com.fms.common.detect.EventDetector;
import com.fms.common.detect.VehicleSnapshot;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v2.domain.detection.entity.TripEventRecord;
import com.fms.v2.domain.detection.entity.VehicleStateRecord;
import com.fms.v2.domain.detection.repository.TripEventRecordRepository;
import com.fms.v2.domain.detection.repository.VehicleStateRecordRepository;
import com.fms.v2.domain.telemetry.entity.TelemetryChunkRecord;
import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import com.fms.v2.global.config.BatchProperties;
import com.fms.v2.global.enums.ChunkStatus;
import com.fms.v2.global.util.JsonConverter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * 차량 한 대의 대기 묶음을 발생 시각 순서대로 처리한다. 차량 하나 = 트랜잭션 하나.
 * 상태·이벤트·묶음 표시가 함께 커밋되므로, 중간에 실패해도 "이벤트만 저장되고 상태는 그대로"가 생기지 않는다.
 *
 * 늦은 묶음: 첫 데이터 시각이 이미 처리한 마지막 시각보다 이르면 LATE로 표시하고 탐지하지 않는다.
 *           (v1처럼 상태를 과거로 되돌려 유령 이벤트를 만드는 대신, 버리고 개수를 센다)
 */
@Component
@RequiredArgsConstructor
public class VehicleBatchProcessor {

    private final EventDetector eventDetector;
    private final TelemetryChunkRecordRepository chunkRepository;
    private final VehicleStateRecordRepository stateRepository;
    private final TripEventRecordRepository eventRepository;
    private final JsonConverter json;
    private final BatchProperties batchProperties;

    @Transactional
    public BatchResult process(String vehicleId, Instant watermark, Instant now) {
        VehicleStateRecord stateRecord = stateRepository.findById(vehicleId).orElse(null);
        VehicleSnapshot state = stateRecord == null
                ? VehicleSnapshot.initial(vehicleId)
                : json.read(stateRecord.getSnapshot(), VehicleSnapshot.class);

        List<TelemetryChunkRecord> chunks = chunkRepository.findByVehicleIdAndStatusAndLastRecordedAtLessThanEqualOrderByFirstRecordedAtAsc(vehicleId, ChunkStatus.PENDING, watermark);
        if (chunks.isEmpty()) {
            return new BatchResult(0, 0);
        }

        int processed = 0;
        int late = 0;
        for (TelemetryChunkRecord record : chunks) {
            if (isLate(record, state)) {
                record.markLate(now, batchProperties.instanceId());
                late++;
                continue;
            }
            TelemetryChunk chunk = json.read(record.getPayload(), TelemetryChunk.class);
            DetectionResult result = eventDetector.detect(state, chunk);

            eventRepository.saveAll(result.events().stream()
                    .map(event -> TripEventRecord.detected(event, now))
                    .toList());
            state = result.nextSnapshot();
            record.markProcessed(now, batchProperties.instanceId());
            processed++;
        }

        saveState(stateRecord, state, now);
        return new BatchResult(processed, late);
    }

    private boolean isLate(TelemetryChunkRecord record, VehicleSnapshot state) {
        return state.lastRecordedAt() != null && record.getFirstRecordedAt().isBefore(state.lastRecordedAt());
    }

    private void saveState(VehicleStateRecord stateRecord, VehicleSnapshot state, Instant now) {
        String snapshotJson = json.write(state);
        if (stateRecord == null) {
            stateRepository.save(VehicleStateRecord.of(state.vehicleId(), snapshotJson, now));
        } else {
            stateRecord.updateSnapshot(snapshotJson, now); // 변경 감지로 UPDATE
        }
    }
}
