package com.fms.v3.domain.admin.service;

import com.fms.common.trip.TripEvent;
import com.fms.v3.domain.detection.dlq.VehicleHoldRegistry;
import com.fms.v3.domain.detection.entity.TripEventRecord;
import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import com.fms.v3.domain.detection.repository.ChunkLogRecordRepository;
import com.fms.v3.domain.detection.repository.TripEventRecordRepository;
import com.fms.v3.domain.detection.repository.VehicleHoldRecordRepository;
import com.fms.v3.domain.detection.repository.VehicleStateRecordRepository;
import com.fms.v3.global.enums.ChunkStatus;
import com.fms.v3.global.util.ProcessingStats;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
public class AdminService {

    private final ChunkLogRecordRepository chunkLogRepository;
    private final VehicleStateRecordRepository stateRepository;
    private final TripEventRecordRepository eventRepository;
    private final ProcessingStats processingStats;
    private final OrderingStrategy orderingStrategy;
    private final VehicleHoldRecordRepository holdRepository;
    private final VehicleHoldRegistry holdRegistry;

    @Transactional(readOnly = true)
    public List<TripEvent> events() {
        return eventRepository.findAllByOrderByIdAsc().stream()
                .map(TripEventRecord::toTripEvent)
                .toList();
    }

    public record Stats(
            long processed,  // chunk_log 전체 (PROCESSED + LATE). 시뮬레이터 완료 대기 기준
            long duplicatesSkipped,
            long late,
            long failed,
            long held,
            long heldVehicles,
            int buffered,
            Double latencyP50Ms,
            Double latencyP99Ms,
            List<InstanceShareView> instances
    ){
    }

    public record InstanceShareView(String instanceId, long chunks, long vehicles, String partitions){
    }

    @Transactional(readOnly = true)
    public Stats stats(){
        ChunkLogRecordRepository.LatencyStats latency = chunkLogRepository.findProcessingLatency();
        List<InstanceShareView> instances = chunkLogRepository.findShareByInstance().stream()
                .map(s -> new InstanceShareView(s.getInstanceId(), s.getChunks(), s.getVehicles(), s.getPartitions()))
                .toList();
        return new Stats(
                chunkLogRepository.count(),
                processingStats.duplicatesSkipped(),
                chunkLogRepository.countByStatus(ChunkStatus.LATE),
                chunkLogRepository.countByStatus(ChunkStatus.FAILED),
                chunkLogRepository.countByStatus(ChunkStatus.HELD),
                holdRepository.count(),
                orderingStrategy.buffered(),
                latency.getP50(),
                latency.getP99(),
                instances
        );
    }

    @Transactional
    public void reset() {
        chunkLogRepository.truncate();
        stateRepository.truncate();
        eventRepository.truncate();
        processingStats.reset();
        holdRepository.truncate();
        holdRegistry.clear();
    }
}
