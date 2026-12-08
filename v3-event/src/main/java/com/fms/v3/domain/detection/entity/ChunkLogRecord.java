package com.fms.v3.domain.detection.entity;

import com.fms.v3.global.enums.ChunkStatus;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.FieldDefaults;

import java.time.Instant;

@Table(name = "chunk_log")
@Entity
@Getter
@FieldDefaults(level = AccessLevel.PRIVATE)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ChunkLogRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;

    @Column(name = "vehicle_id", nullable = false)
    String vehicleId;

    @Column(name = "chunk_seq", nullable = false)
    Long chunkSeq;

    @Column(name = "kafka_partition", nullable = false)
    Integer kafkaPartition;

    @Column(name = "kafka_offset", nullable = false)
    Long kafkaOffset;

    @Column(name = "produced_at", nullable = false)
    Instant producedAt;

    @Column(name = "processed_at", nullable = false)
    Instant processedAt;

    @Column(name = "processed_by", nullable = false)
    String processedBy;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    ChunkStatus status;

    public static ChunkLogRecord of(String vehicleId, long chunkSeq, ChunkMeta meta, Instant now, String instanceId, ChunkStatus status) {
        ChunkLogRecord record = new ChunkLogRecord();
        record.vehicleId = vehicleId;
        record.chunkSeq = chunkSeq;
        record.kafkaPartition = meta.partition();
        record.kafkaOffset = meta.offset();
        record.producedAt = meta.producedAt();
        record.processedAt = now;
        record.processedBy = instanceId;
        record.status = status;
        return record;
    }

    public static ChunkLogRecord processed(String vehicleId, long chunkSeq, ChunkMeta meta, Instant now, String instanceId) {
        return of(vehicleId, chunkSeq, meta, now, instanceId, ChunkStatus.PROCESSED);
    }

    public static ChunkLogRecord late(String vehicleId, long chunkSeq, ChunkMeta meta, Instant now, String instanceId) {
        return of(vehicleId, chunkSeq, meta, now, instanceId, ChunkStatus.LATE);
    }
}
