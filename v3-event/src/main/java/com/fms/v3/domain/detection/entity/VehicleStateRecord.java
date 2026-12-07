package com.fms.v3.domain.detection.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.FieldDefaults;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;

@Table(name = "vehicle_state")
@Entity
@Getter
@FieldDefaults(level = AccessLevel.PRIVATE)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class VehicleStateRecord {

    @Id
    @Column(name = "vehicle_id", nullable = false)
    String vehicleId;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(columnDefinition = "jsonb", nullable = false)
    String snapshot;

    @Column(name = "updated_at", nullable = false)
    Instant updatedAt;

    public static VehicleStateRecord of(String vehicleId, String snapshotJson, Instant now) {
        VehicleStateRecord record = new VehicleStateRecord();
        record.vehicleId = vehicleId;
        record.snapshot = snapshotJson;
        record.updatedAt = now;
        return record;
    }

    public void updateSnapshot(String snapshotJson, Instant now) {
        this.snapshot = snapshotJson;
        this.updatedAt = now;
    }
}
