package com.fms.v3.domain.detection.entity;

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

    public static ChunkLogRecord processed(String vehicleId, long chunkSeq, ChunkMeta meta, Instant now, String instanceId) {
        ChunkLogRecord record = new ChunkLogRecord();
        record.vehicleId = vehicleId;
        record.chunkSeq = chunkSeq;
        record.kafkaPartition = meta.partition();
        record.kafkaOffset = meta.offset();
        record.producedAt = meta.producedAt();
        record.processedAt = now;
        record.processedBy = instanceId;
        return record;
    }
}
