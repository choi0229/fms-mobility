package com.fms.common.detect;

import com.fms.common.telemetry.VehicleState;
import com.fms.common.trip.TripEvent;
import com.fms.common.trip.TripEventType;

import java.util.Optional;

/**
 * 상태 데이터 한 점을 보고 시동 변화를 판단한다.
 * 직전 상태와 시동 값이 다르면 OFF → ON 은 TRIP_START, ON → OFF 는 TRIP_END. 같으면 이벤트 없음.
 *
 * 묶음 전체가 아니라 한 점씩 판단하는 이유: 위치 데이터와 시간순으로 섞어서 처리해야
 * "시동 ON 상태에서 주차장 진입" 같은 조합을 올바르게 판정할 수 있다. (TripEventDetector 참고)
 */
public class IgnitionDetector {

    public Optional<TripEvent> onState(VehicleSnapshot current, VehicleState state) {
        if (state.ignitionOn() == current.ignitionOn()) {
            return Optional.empty();
        }

        TripEventType type = state.ignitionOn() ? TripEventType.TRIP_START : TripEventType.TRIP_END;
        return Optional.of(TripEvent.of(current.vehicleId(), type, state.recordedAt()));
    }
}
