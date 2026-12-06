package com.fms.v2.domain.detection.service;

import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import com.fms.v2.global.enums.ChunkStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * 워터마크 이전 묶음이 있는 차량을 찾아 차량별로 처리한다.
 *
 * synchronized: 같은 인스턴스 안에서 스케줄러와 flush가 동시에 돌지 않게 한다.
 * 인스턴스가 여러 개일 때의 보호는 분산락 단계에서 차량별 락으로 바꾼다.
 */
@Service
@RequiredArgsConstructor
public class DetectionService {

    // flush용: Postgres timestamptz 범위 안의 충분히 먼 미래
    public static final Instant FLUSH_WATERMARK = Instant.parse("9999-12-31T23:59:59Z");

    private final TelemetryChunkRecordRepository chunkRepository;
    private final VehicleBatchProcessor processor;

    public synchronized BatchResult runOnce(Instant watermark) {
        List<String> vehicleIds = chunkRepository.findVehicleIdsReady(ChunkStatus.PENDING, watermark);
        Instant now = Instant.now();

        BatchResult total = BatchResult.empty();
        for (String vehicleId : vehicleIds) {
            total = total.plus(processor.process(vehicleId, watermark, now));
        }
        return total;
    }
}
