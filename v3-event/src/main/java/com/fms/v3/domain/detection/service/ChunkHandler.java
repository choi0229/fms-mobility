package com.fms.v3.domain.detection.service;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.global.util.ProcessingStats;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Component;

/**
 * 청크 하나를 최종 처리한다. 순서 전략이 "이제 처리해도 된다"고 판단한 청크만 여기로 온다.
 * 처리 결과(DUPLICATE)와 충돌(좀비 컨슈머)을 집계·로그로 남긴다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ChunkHandler {

    private final ChunkProcessor processor;
    private final ProcessingStats processingStats;

    public ProcessOutcome handle(TelemetryChunk chunk, ChunkMeta meta, LatePolicy latePolicy) {
        ProcessOutcome outcome;
        try {
            outcome = processor.process(chunk, meta, latePolicy);
        } catch (DataIntegrityViolationException | ObjectOptimisticLockingFailureException e) {
            log.warn("[conflict] {}#{} partition={} offset={} {} → rollback, retry",
                    chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset(),
                    e.getClass().getSimpleName());
            throw e;
        }
        if(outcome == ProcessOutcome.DUPLICATE){
            processingStats.duplicateSkipped();
            log.info("[dedup] skip {}#{} partition={} offset={}",
                    chunk.vehicleId(), chunk.chunkSeq(), meta.partition(), meta.offset());
        } else if(outcome == ProcessOutcome.LATE){
            log.info("[late] drop {}#{} first={} partition={} offset={}",
                    chunk.vehicleId(), chunk.chunkSeq(), meta.firstRecordedAt(), meta.partition(), meta.offset());
        }
        return outcome;
    }
}
