package com.fms.common.trip;

import java.time.Instant;

/**
 * 탐지된(또는 정답으로 기록된) 트립 이벤트.
 *
 * @param geofenceId GEOFENCE_ENTER / GEOFENCE_EXIT일 때만 값이 있다. 나머지는 null.
 */
public record TripEvent(
        String vehicleId,
        TripEventType type,
        Instant occurredAt,
        String geofenceId
) {
    public static TripEvent of(String vehicleId, TripEventType type, Instant occurredAt) {
        return new TripEvent(vehicleId, type, occurredAt, null);
    }
}
