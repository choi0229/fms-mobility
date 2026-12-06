package com.fms.v2.domain.telemetry.repository;

import com.fms.v2.domain.telemetry.entity.TelemetryChunkRecord;
import com.fms.v2.global.enums.ChunkStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface TelemetryChunkRecordRepository extends JpaRepository<TelemetryChunkRecord, Long> {

    /**
     * 같은 (차량, 묶음 번호)가 다시 오면 무시한다.
     * @return 저장된 행 수. 중복이면 0
     */
    @Modifying
    @Query(
            value = """
            INSERT INTO telemetry_chunk
                    (vehicle_id, chunk_seq, first_recorded_at, last_recorded_at, payload, status, received_at)
            VALUES
                    (:vehicleId, :chunkSeq, :firstRecordedAt, :lastRecordedAt, CAST(:payload AS jsonb), 'PENDING', now())
            ON CONFLICT (vehicle_id, chunk_seq) DO NOTHING
        """, nativeQuery = true)
    int insertIgnoringDuplicate(
            @Param("vehicleId") String vehicleId,
            @Param("chunkSeq") long chunkSeq,
            @Param("firstRecordedAt") Instant firstRecordedAt,
            @Param("lastRecordedAt") Instant lastRecordedAt,
            @Param("payload") String payload
    );

    @Modifying
    @Query(value = "TRUNCATE TABLE telemetry_chunk RESTART IDENTITY", nativeQuery = true)
    void truncate();

    // 받은 묶음 중 가장 늦은 데이터 시각. 워터마크 계산에 쓴다
    @Query("select max(c.lastRecordedAt) from TelemetryChunkRecord c")
    Optional<Instant> findMaxLastRecordedAt();

    // 워터마크 이전에 끝난 대기 묶음이 있는 차량
    @Query("""
        select distinct c.vehicleId from TelemetryChunkRecord c
        where c.status = :status and c.lastRecordedAt <= :watermark
    """)
    List<String> findVehicleIdsReady(@Param("status")ChunkStatus status, @Param("watermark") Instant watermark);

    // 한 차량의 대기 묶음을 발생 시각 순으로
    List<TelemetryChunkRecord> findByVehicleIdAndStatusAndLastRecordedAtLessThanEqualOrderByFirstRecordedAtAsc(String vehicleId, ChunkStatus status, Instant watermark);

    long countByStatus(ChunkStatus status);

    // 처리된 묶음의 수신 → 처리 지연(ms) p50, p99 (벽시계 기준)
    @Query(value = """
            select
              percentile_cont(0.5)  within group (order by extract(epoch from (processed_at - received_at)) * 1000) as p50,
              percentile_cont(0.99) within group (order by extract(epoch from (processed_at - received_at)) * 1000) as p99
            from telemetry_chunk
            where status = 'PROCESSED'
            """, nativeQuery = true)
    LatencyStats findProcessingLatency();

    interface LatencyStats {
        Double getP50();
        Double getP99();
    }

    @Query(value = """
        select processed_by as instanceId,
            count(*) as chunks,
            count(distinct vehicle_id) as vehicles
        from telemetry_chunk
        where status = 'PROCESSED'
        group by processed_by
        order by processed_by
    """, nativeQuery = true)
    List<InstanceShare> findShareByInstance();

    interface InstanceShare {
        String getInstanceId();
        Long getChunks();
        Long getVehicles();
    }
}
