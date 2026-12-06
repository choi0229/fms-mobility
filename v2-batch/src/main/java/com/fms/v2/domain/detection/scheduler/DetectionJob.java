package com.fms.v2.domain.detection.scheduler;

import com.fms.v2.domain.detection.service.BatchResult;
import com.fms.v2.domain.detection.service.DetectionService;
import com.fms.v2.domain.detection.service.RunResult;
import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import com.fms.v2.global.config.BatchProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Optional;

/**
 * 주기적으로 워터마크를 계산해 배치를 돌린다.
 * 워터마크 = 받은 묶음 중 가장 늦은 데이터 시각 − 허용 지연 (이벤트 시간 기준)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DetectionJob {

    private final TelemetryChunkRecordRepository chunkRepository;
    private final DetectionService detectionService;
    private final BatchProperties properties;

    @Scheduled(fixedDelayString = "${v2.batch.interval-ms}")
    public void run() {
        Optional<Instant> maxRecordedAt = chunkRepository.findMaxLastRecordedAt();
        if (maxRecordedAt.isEmpty()) {
            return;
        }
        Instant watermark = maxRecordedAt.get().minus(properties.allowedLateness());
        RunResult result = detectionService.runOnce(watermark);
        if (result.processed() > 0 || result.late() > 0) {
            log.info("[batch] watermark={}, processed={}, late={}, skipped={}, failed={}",
                    watermark, result.processed(), result.late(), result.skipped(), result.failed());
        }
    }
}
