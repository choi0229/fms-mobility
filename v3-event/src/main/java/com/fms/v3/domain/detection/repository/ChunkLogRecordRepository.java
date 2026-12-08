package com.fms.v3.domain.detection.repository;

import com.fms.v3.domain.detection.entity.ChunkLogRecord;
import com.fms.v3.global.enums.ChunkStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface ChunkLogRecordRepository extends JpaRepository<ChunkLogRecord, Long> {

    @Modifying
    @Query(value = "TRUNCATE TABLE chunk_log RESTART IDENTITY", nativeQuery = true)
    void truncate();

    // 전송 -> 처리 지연(ms) p50, p99 (벽시계 기준)
    @Query(value = """
        select
            percentile_cont(0.5)  within group (order by extract(epoch from (processed_at - produced_at)) * 1000) as p50,
            percentile_cont(0.99) within group (order by extract(epoch from (processed_at - produced_at)) * 1000) as p99
        from chunk_log
        where status = 'PROCESSED'
    """, nativeQuery = true)
    LatencyStats findProcessingLatency();

    interface LatencyStats{
        Double getP50();
        Double getP99();
    }

    // 인스턴스별 처리량과 맡은 파티션
    @Query(value = """
            select processed_by as instanceId,
                   count(*) as chunks,
                   count(distinct vehicle_id) as vehicles,
                   string_agg(distinct kafka_partition::text, ',') as partitions
            from chunk_log
            group by processed_by
            order by processed_by
            """, nativeQuery = true)
    List<InstanceShare> findShareByInstance();

    interface InstanceShare{
        String getInstanceId();
        Long getChunks();
        Long getVehicles();
        String getPartitions();
    }

    boolean existsByVehicleIdAndChunkSeq(String vehicleId, Long chunkSeq);

    long countByStatus(ChunkStatus status);
}
