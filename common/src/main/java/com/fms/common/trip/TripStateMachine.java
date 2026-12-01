package com.fms.common.trip;

import com.fms.common.detect.VehicleSnapshot;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

import static com.fms.common.trip.TripEventType.*;

/**
 * 차량 한 대의 상태에서 이벤트가 나와도 되는지(isAllowed), 나온 뒤의 상태는 무엇인지(apply) 정의한다.
 * 탐지기(발행 전 검사)와 SequenceVerifier(사후 채점)가 같은 규칙을 쓴다.
 *
 * 상태 = 시동(ignitionOn) + 안에 있는 주차장 목록(insideGeofenceIds). 둘은 서로 독립이다.
 *   TRIP_START          시동 OFF → ON
 *   TRIP_END            시동 ON  → OFF
 *   GEOFENCE_ENTER(id)  시동 ON 이고 id가 목록에 없을 때 → 목록에 추가
 *   GEOFENCE_EXIT(id)   시동 ON 이고 id가 목록에 있을 때 → 목록에서 제거
 *
 * 결정 사항
 *   - 주차장 안에서 시동을 끄고 다시 켜도 주차장 목록은 유지한다 (ENTER → END → START → EXIT 허용)
 *   - 통과(ENTER → EXIT)는 허용한다. 주차 여부 판단은 체류 시간 필터의 일이다
 *   - 여러 주차장이 겹치면 동시에 여러 개 안에 있을 수 있다
 *   - 시동이 꺼진 상태의 위치 변화(견인 등)는 범위 밖이다
 */
public final class TripStateMachine {

    private TripStateMachine() {
    }

    // 현재 상태에서 이 이벤트가 나와도 되는가
    public static boolean isAllowed(VehicleSnapshot state, TripEvent event) {
        requireSameVehicle(state, event);

        return switch (event.type()) {
            case TRIP_START -> !state.ignitionOn();
            case TRIP_END -> state.ignitionOn();
            case GEOFENCE_ENTER -> state.ignitionOn()
                    && event.geofenceId() != null
                    && !state.insideGeofenceIds().contains(event.geofenceId());
            case GEOFENCE_EXIT -> state.ignitionOn()
                    && event.geofenceId() != null
                    && state.insideGeofenceIds().contains(event.geofenceId());
        };
    }

    // 이벤트를 적용한 다음 상태
    public static VehicleSnapshot apply(VehicleSnapshot state, TripEvent event) {
        if(!isAllowed(state, event)) {
            throw new IllegalStateException("허용되지 않는 전이: state=" + state + ", event=" + event);
        }

        boolean ignitionOn = switch (event.type()) {
            case TRIP_START -> true;
            case TRIP_END -> false;
            case GEOFENCE_ENTER, GEOFENCE_EXIT -> state.ignitionOn();
        };

        Set<String> inside = new HashSet<>(state.insideGeofenceIds());
        switch (event.type()) {
            case GEOFENCE_ENTER -> inside.add(event.geofenceId());
            case GEOFENCE_EXIT -> inside.remove(event.geofenceId());
            default -> {}
        }

        return new VehicleSnapshot(
                state.vehicleId(),
                ignitionOn,
                Set.copyOf(inside),
                event.type(),
                state.lastChunkSeq(),
                event.occurredAt()
        );
    }


    private static void requireSameVehicle(VehicleSnapshot state, TripEvent event) {
        if(!Objects.equals(state.vehicleId(), event.vehicleId())) {
            throw new IllegalArgumentException("차량이 다르다: state=" + state.vehicleId() + ", event=" + event.vehicleId());
        }
    }
}
