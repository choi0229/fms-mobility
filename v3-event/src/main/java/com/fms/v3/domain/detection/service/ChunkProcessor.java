package com.fms.v3.domain.detection.service;

import com.fms.common.detect.DetectionResult;
import com.fms.common.detect.EventDetector;
import com.fms.common.detect.VehicleSnapshot;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkLogRecord;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.entity.TripEventRecord;
import com.fms.v3.domain.detection.entity.VehicleStateRecord;
import com.fms.v3.domain.detection.repository.ChunkLogRecordRepository;
import com.fms.v3.domain.detection.repository.TripEventRecordRepository;
import com.fms.v3.domain.detection.repository.VehicleStateRecordRepository;
import com.fms.v3.global.config.V3Properties;
import com.fms.v3.global.util.FaultInjector;
import com.fms.v3.global.util.JsonConverter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * 묶음 하나를 도착 순서대로 즉시 처리한다. 묶음 하나 = 트랜잭션 하나.
 *
 * v3-A는 순서 보정을 하지 않는다. 같은 차량은 같은 파티션 → 같은 스레드에서 처리되므로 동시 처리는 없지만,
 * 역순으로 도착한 묶음은 그대로 처리한다 (재정렬은 v3-B).
 *  멱등: 이미 처리한 (vehicleId, chunkSeq)는 DUPLICATE로 건너뛴다.
 *       경합으로 검사를 통과해도 chunk_log UNIQUE와 vehicle_state @Version이 트랜잭션 전체를 롤백시킨다.
 */
@Service
@RequiredArgsConstructor
public class ChunkProcessor {

    private final EventDetector eventDetector;
    private final VehicleStateRecordRepository stateRepository;
    private final TripEventRecordRepository eventRepository;
    private final ChunkLogRecordRepository chunkLogRepository;
    private final JsonConverter json;
    private final V3Properties properties;
    private final FaultInjector faultInjector;

    @Transactional
    public ProcessOutcome process(TelemetryChunk chunk, ChunkMeta meta, LatePolicy latePolicy) {
        if (chunkLogRepository.existsByVehicleIdAndChunkSeq(chunk.vehicleId(), chunk.chunkSeq())) {
            return ProcessOutcome.DUPLICATE;
        }
        Instant now = Instant.now();

        VehicleStateRecord stateRecord = stateRepository.findById(chunk.vehicleId()).orElse(null);
        faultInjector.pauseIfTarget(chunk.vehicleId(), chunk.chunkSeq());
        faultInjector.failIfTarget(chunk.vehicleId(), chunk.chunkSeq());
        VehicleSnapshot state = stateRecord == null
                ? VehicleSnapshot.initial(chunk.vehicleId())
                : json.read(stateRecord.getSnapshot(), VehicleSnapshot.class);

        if (latePolicy == LatePolicy.DROP && isLate(meta, state)) {
            chunkLogRepository.save(ChunkLogRecord.late(
                    chunk.vehicleId(), chunk.chunkSeq(), meta, now, properties.instanceId()
            ));
            return ProcessOutcome.LATE;
        }

        DetectionResult result = eventDetector.detect(state, chunk);
        eventRepository.saveAll(result.events().stream()
                .map(event -> TripEventRecord.detected(event, now))
                .toList());

        String snapshotJson = json.write(result.nextSnapshot());
        if(stateRecord == null){
            stateRepository.save(VehicleStateRecord.of(chunk.vehicleId(), snapshotJson, now));
        } else {
            stateRecord.updateSnapshot(snapshotJson, now);
        }

        chunkLogRepository.save(ChunkLogRecord.processed(
                chunk.vehicleId(), chunk.chunkSeq(), meta, now, properties.instanceId()
        ));
        return ProcessOutcome.PROCESSED;
    }

    // v2 VehicleBatchProcessor.isLate와 같은 규칙
    private boolean isLate(ChunkMeta meta, VehicleSnapshot state) {
        return state.lastRecordedAt() != null && meta.firstRecordedAt().isBefore(state.lastRecordedAt());
    }
}
