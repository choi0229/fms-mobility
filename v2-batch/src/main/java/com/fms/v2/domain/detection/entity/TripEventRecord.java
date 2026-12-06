package com.fms.v2.domain.detection.entity;

import com.fms.common.trip.TripEvent;
import com.fms.common.trip.TripEventType;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.FieldDefaults;

import java.time.Instant;

@Table(name = "trip_event")
@Entity
@Getter
@FieldDefaults(level = AccessLevel.PRIVATE)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class TripEventRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;

    @Column(name = "vehicle_id", nullable = false)
    String vehicleId;

    @Enumerated(EnumType.STRING)
    @Column(name = "type", nullable = false)
    TripEventType type;

    @Column(name = "occurred_at", nullable = false)
    Instant occurredAt;

    @Column(name = "geofence_id")
    String geofenceId;

    @Column(name = "detected_at", nullable = false)
    Instant detectedAt;

    public static TripEventRecord detected(TripEvent event, Instant now) {
        TripEventRecord record = new TripEventRecord();
        record.vehicleId = event.vehicleId();
        record.type = event.type();
        record.occurredAt = event.occurredAt();
        record.geofenceId = event.geofenceId();
        record.detectedAt = now;
        return record;
    }

    public TripEvent toTripEvent() {
        return new TripEvent(vehicleId, type, occurredAt, geofenceId);
    }
}
