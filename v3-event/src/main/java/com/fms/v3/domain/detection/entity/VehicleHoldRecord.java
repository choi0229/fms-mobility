package com.fms.v3.domain.detection.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.FieldDefaults;

import java.time.Instant;

@Table(name = "vehicle_hold")
@Entity
@Getter
@FieldDefaults(level = AccessLevel.PRIVATE)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class VehicleHoldRecord {

    private static final int REASON_MAX = 512;

    @Id
    @Column(name = "vehicle_id", nullable = false)
    String vehicleId;

    @Column(name = "chunk_seq")
    Long chunkSeq;

    @Column(name = "reason", nullable = false)
    String reason;

    @Column(name = "held_at", nullable = false)
    Instant heldAt;

    public static VehicleHoldRecord of(String vehicleId, Long chunkSeq, String reason, Instant now) {
        VehicleHoldRecord record = new VehicleHoldRecord();
        record.vehicleId = vehicleId;
        record.chunkSeq = chunkSeq;
        record.reason = reason;
        record.heldAt = now;
        return record;
    }

}
