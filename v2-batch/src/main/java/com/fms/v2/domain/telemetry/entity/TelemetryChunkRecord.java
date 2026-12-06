package com.fms.v2.domain.telemetry.entity;

import com.fms.v2.global.enums.ChunkStatus;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.FieldDefaults;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;

@Table(name = "telemetry_chunk")
@Entity
@Getter
@FieldDefaults(level = AccessLevel.PRIVATE)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class TelemetryChunkRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;

    @Column(name = "vehicle_id", nullable = false)
    String vehicleId;

    @Column(name = "chunk_seq", nullable = false)
    Long chunkSeq;

    @Column(name = "first_recorded_at", nullable = false)
    Instant firstRecordedAt;

    @Column(name = "last_recorded_at", nullable = false)
    Instant lastRecordedAt;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(columnDefinition = "jsonb", nullable = false)
    String payload;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    ChunkStatus status;

    @Column(name = "received_at", nullable = false)
    Instant receivedAt;

    @Column(name = "processed_at")
    Instant processedAt;

    @Column(name = "processed_by")
    String processedBy;

    public void markProcessed(Instant now, String instanceId) {
        this.status = ChunkStatus.PROCESSED;
        this.processedAt = now;
        this.processedBy = instanceId;
    }

    public void markLate(Instant now, String instanceId) {
        this.status = ChunkStatus.LATE;
        this.processedAt = now;
        this.processedBy = instanceId;
    }
}
