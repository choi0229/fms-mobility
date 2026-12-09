package com.fms.v3.domain.detection.dlq;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkLogRecord;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.entity.VehicleHoldRecord;
import com.fms.v3.domain.detection.repository.ChunkLogRecordRepository;
import com.fms.v3.domain.detection.repository.VehicleHoldRecordRepository;
import com.fms.v3.domain.detection.service.ProcessOutcome;
import com.fms.v3.global.config.V3Properties;
import com.fms.v3.global.enums.ChunkStatus;
import com.fms.v3.global.util.JsonConverter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * 탐지하지 않을 묶음을 DLQ로 보내고 기록한다. DB 기록을 먼저 하고 DLQ 전송을 마지막에 둔다.
 * 전송이 실패하면 예외로 DB 기록도 롤백된다. 커밋 직전에 죽으면 DLQ에 같은 묶음이 두 번 갈 수 있다(최소 한 번).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DeadLetterService {

    private final DeadLetterPublisher publisher;
    private final VehicleHoldRecordRepository holdRepository;
    private final ChunkLogRecordRepository chunkLogRepository;
    private final JsonConverter json;
    private final V3Properties properties;

    // 재시도 후에도 실패: 차량 보류를 시작한다
    @Transactional
    public ProcessOutcome failed(TelemetryChunk chunk, ChunkMeta meta, RuntimeException cause){
        Instant now = Instant.now();
        String error = describe(cause);
        holdRepository.save(VehicleHoldRecord.of(chunk.vehicleId(), chunk.chunkSeq(), error, now));
        chunkLogRepository.save(ChunkLogRecord.of(chunk.vehicleId(), chunk.chunkSeq(), meta, now,
                properties.instanceId(), ChunkStatus.FAILED));
        publisher.send(chunk.vehicleId(), json.write(chunk), DeadLetterReason.FAILED, error, meta.partition(), meta.offset());
        log.warn("[dlq] failed {}#{} partition={} offset={} → hold vehicle ({})",
                chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset(), error);
        return ProcessOutcome.DEAD_LETTERED;
    }

    // 보류 중인 차량의 묶음
    @Transactional
    public ProcessOutcome held(TelemetryChunk chunk, ChunkMeta meta) {
        if (chunkLogRepository.existsByVehicleIdAndChunkSeq(chunk.vehicleId(), chunk.chunkSeq())) {
            return ProcessOutcome.DUPLICATE;   // 커밋 전에 죽어 재전달된 것
        }
        chunkLogRepository.save(ChunkLogRecord.of(chunk.vehicleId(), chunk.chunkSeq(), meta, Instant.now(),
                properties.instanceId(), ChunkStatus.HELD));
        publisher.send(chunk.vehicleId(), json.write(chunk), DeadLetterReason.HELD, "vehicle held", meta.partition(), meta.offset());
        log.info("[dlq] held {}#{} partition={} offset={}", chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset());
        return ProcessOutcome.DEAD_LETTERED;
    }

    // 역직렬화 실패: 번호를 몰라 chunk_log에는 남기지 않는다. key(차량)가 있으면 그 차량을 보류한다
    @Transactional
    public void unreadable(String vehicleId, String payload, int partition, long offset, RuntimeException cause) {
        String error = describe(cause);
        if (vehicleId != null) {
            holdRepository.save(VehicleHoldRecord.of(vehicleId, null, "unreadable: " + error, Instant.now()));
        }
        publisher.send(vehicleId, payload, DeadLetterReason.UNREADABLE, error, partition, offset);
        log.warn("[dlq] unreadable key={} partition={} offset={} ({})", vehicleId, partition, offset, error);
    }

    private static String describe(Throwable e) {
        return e.getClass().getSimpleName() + ": " + e.getMessage();
    }
}
