package com.fms.common.trip;

import org.junit.jupiter.api.Test;

import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;

/** 확실한 규칙만 미리 적어 두었다. 애매한 경우(TripStateMachine의 TODO)는 직접 정하고 테스트를 추가하자. */
class TripStateMachineTest {

    @Test
    void 첫_이벤트는_주행_시작이어야_한다() {
        assertThat(TripStateMachine.isAllowed(null, TRIP_START)).isTrue();
        assertThat(TripStateMachine.isAllowed(null, TRIP_END)).isFalse();
    }

    @Test
    void 주행_시작이_연속으로_올_수_없다() {
        assertThat(TripStateMachine.isAllowed(TRIP_START, TRIP_START)).isFalse();
    }

    @Test
    void 주행_중에는_주차장에_진입할_수_있다() {
        assertThat(TripStateMachine.isAllowed(TRIP_START, GEOFENCE_ENTER)).isTrue();
    }

    @Test
    void 주행_종료_뒤에는_새_주행_시작만_올_수_있다() {
        assertThat(TripStateMachine.isAllowed(TRIP_END, TRIP_START)).isTrue();
        assertThat(TripStateMachine.isAllowed(TRIP_END, TRIP_END)).isFalse();
    }
}
