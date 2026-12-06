package com.fms.v2.domain.detection.service;

import com.fms.v2.domain.detection.lock.VehicleLock;
import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import com.fms.v2.global.enums.ChunkStatus;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 워터마크 이전 묶음이 있는 차량을 찾아 차량별로 처리한다.
 *
 * synchronized: 같은 인스턴스 안에서 스케줄러와 flush가 동시에 돌지 않게 한다.
 * 인스턴스 사이의 동시 처리는 VehicleLock이 막는다. 락 사용 여부는 v2.lock.enabled로 정한다.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE)
public class DetectionService {

    // flush용: Postgres timestamptz 범위 안의 충분히 먼 미래
    public static final Instant FLUSH_WATERMARK = Instant.parse("9999-12-31T23:59:59Z");

    private final TelemetryChunkRecordRepository chunkRepository;
    private final VehicleBatchProcessor processor;
    private final VehicleLock vehicleLock;

    // synchronized: 같은 인스턴스 안에서 스케줄러와 flush가 겹치지 않게만 막는다.
    // 인스턴스 사이의 동시 처리는 VehicleLock이 담당한다.
    public synchronized RunResult runOnce(Instant watermark) {
        List<String> vehicleIds = chunkRepository.findVehicleIdsReady(ChunkStatus.PENDING, watermark);
        Instant now = Instant.now();

        int processed = 0;
        int late = 0;
        int skipped = 0;
        int failed = 0;

        for (String vehicleId : vehicleIds) {
            AtomicReference<BatchResult> result = new AtomicReference<>();
            try {
                boolean ran = vehicleLock.tryRun(vehicleId, () -> result.set(processor.process(vehicleId, watermark, now)));
                if(!ran) {
                    skipped++;
                    continue;
                }
                processed += result.get().processed();
                late += result.get().late();
            } catch (RuntimeException e) {
                failed++;
                log.warn("[batch] vehicle {} failed: {}", vehicleId, e.getMessage());
            }
        }
        return new RunResult(vehicleIds.size(), processed, late, skipped, failed);
    }
}
