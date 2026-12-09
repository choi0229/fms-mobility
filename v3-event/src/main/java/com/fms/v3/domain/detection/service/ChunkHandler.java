package com.fms.v3.domain.detection.service;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.dlq.DeadLetterService;
import com.fms.v3.domain.detection.dlq.FailureClassifier;
import com.fms.v3.domain.detection.dlq.VehicleHoldRegistry;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.global.config.DlqProperties;
import com.fms.v3.global.util.ProcessingStats;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Component;

/**
 * 청크 하나를 최종 처리한다. 순서 전략이 "이제 처리해도 된다"고 판단한 청크만 여기로 온다.
 * 실패 처리:
 *   묶음 탓       : max-attempts번 시도 후 DLQ + 차량 보류. 예외를 올리지 않으므로 파티션은 계속 흐른다
 *   인프라 탓     : 예외를 올린다 → 컨테이너가 파티션째 재시도 (KafkaConsumerConfig)
 *   좀비 충돌     : 예외를 올린다 → 롤백 후 재전달되면 DUPLICATE
 * 보류 중인 차량의 묶음은 탐지하지 않고 DLQ로 보낸다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ChunkHandler {

    private final ChunkProcessor processor;
    private final ProcessingStats processingStats;
    private final VehicleHoldRegistry holdRegistry;
    private final DeadLetterService deadLetterService;
    private final DlqProperties dlqProperties;

    public ProcessOutcome handle(TelemetryChunk chunk, ChunkMeta meta, LatePolicy latePolicy) {
        ProcessOutcome outcome = holdRegistry.isHeld(chunk.vehicleId())
                ? deadLetterService.held(chunk, meta)
                : processWithRetry(chunk, meta, latePolicy);

        if (outcome == ProcessOutcome.DUPLICATE) {
            processingStats.duplicateSkipped();
            log.info("[dedup] skip {}#{} partition={} offset={}",
                    chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset());
        } else if (outcome == ProcessOutcome.LATE) {
            log.info("[late] drop {}#{} first={} partition={} offset={}",
                    chunk.vehicleId(), chunk.chunkSeq(), meta.firstRecordedAt(), meta.partition(), meta.offset());
        }
        return outcome;
    }

    private ProcessOutcome processWithRetry(TelemetryChunk chunk, ChunkMeta meta, LatePolicy latePolicy) {
        for (int attempt = 1; ; attempt++) {
            try {
                return processor.process(chunk, meta, latePolicy);
            } catch (DataIntegrityViolationException | ObjectOptimisticLockingFailureException e) {
                log.warn("[conflict] {}#{} partition={} offset={} {} → rollback, retry",
                        chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset(),
                        e.getClass().getSimpleName());
                throw e;
            } catch (RuntimeException e) {
                if (FailureClassifier.isInfrastructure(e)) {
                    log.warn("[infra] {}#{} partition={} offset={} {} → retry partition",
                            chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset(),
                            e.getClass().getSimpleName(), e);
                    throw e;
                }
                if (attempt < dlqProperties.maxAttempts()) {
                    log.warn("[retry] {}#{} attempt {}/{} {}", chunk.vehicleId(), chunk.chunkSeq(),
                            attempt, dlqProperties.maxAttempts(), e.getClass().getSimpleName(), e);
                    continue;
                }
                ProcessOutcome outcome = deadLetterService.failed(chunk, meta, e);
                holdRegistry.markHeld(chunk.vehicleId());   // 보류 기록이 커밋된 뒤
                return outcome;
            }
        }
    }
}