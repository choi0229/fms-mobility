package com.fms.v2.domain.telemetry.repository;

import com.fms.v2.domain.telemetry.entity.TelemetryChunkRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;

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
}
