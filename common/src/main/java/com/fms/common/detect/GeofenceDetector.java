package com.fms.common.detect;

import com.fms.common.geo.GeofenceIndex;
import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.trip.TripEvent;
import com.fms.common.trip.TripEventType;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 위치 데이터 한 점을 보고 주차장 진입·이탈을 판단한다.
 *
 *   직전에 안에 있던 주차장(insideGeofenceIds)과 지금 점이 들어 있는 주차장을 비교한다.
 *   - 지금만 있는 주차장 → GEOFENCE_ENTER
 *   - 직전에만 있던 주차장 → GEOFENCE_EXIT
 *   - 시동이 꺼져 있으면 판단하지 않는다 (지오펜스 이벤트는 주행 중에만 발생)
 *   - 같은 순간에 이탈과 진입이 같이 생기면 EXIT 먼저, 같은 종류는 주차장 ID 순
 *
 * GPS 튐 대응(히스테리시스, 체류 시간)은 실험 4-B에서 추가한다.
 */
public class GeofenceDetector {

    private final GeofenceIndex index;

    public GeofenceDetector(GeofenceIndex index) {
        this.index = index;
    }

    public List<TripEvent> onPoint(VehicleSnapshot current, GpsPoint point) {
        if(!current.ignitionOn()) {
            return List.of();
        }

        Set<String> before = current.insideGeofenceIds();
        List<String> now = index.containing(point.lat(), point.lon());

        List<TripEvent> events = new ArrayList<>();
        before.stream()
                .filter(id -> !now.contains(id))
                .sorted()
                .forEach(id -> events.add(new TripEvent(current.vehicleId(), TripEventType.GEOFENCE_EXIT, point.recordedAt(), id)));
        now.stream()                                  // 인덱스가 id 순으로 준다
                .filter(id -> !before.contains(id))
                .forEach(id -> events.add(new TripEvent(current.vehicleId(), TripEventType.GEOFENCE_ENTER, point.recordedAt(), id)));
        return events;
    }
}
