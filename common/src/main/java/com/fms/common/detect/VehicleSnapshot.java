package com.fms.common.detect;

import com.fms.common.trip.TripEventType;

import java.time.Instant;
import java.util.Set;

/**
 * 탐지에 필요한 차량의 직전 상태. v1은 Redis 캐시, v2는 RDB, v3는 Mongo에 저장한다.
 * 저장 위치만 다르고 이 모양은 버전과 무관하게 같다.
 */
public record VehicleSnapshot(
        String vehicleId,
        boolean ignitionOn,
        Set<String> insideGeofenceIds,
        TripEventType lastEventType,
        long lastChunkSeq,
        Instant lastRecordedAt
) {
    public static VehicleSnapshot initial(String vehicleId) {
        return new VehicleSnapshot(vehicleId, false, Set.of(), null, -1, null);
    }
}
