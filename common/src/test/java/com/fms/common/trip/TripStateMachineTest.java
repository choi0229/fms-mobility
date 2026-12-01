package com.fms.common.trip;

import com.fms.common.detect.VehicleSnapshot;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Set;

import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TripStateMachineTest {

    private static final Instant T = Instant.parse("2026-12-01T09:00:00Z");

    private VehicleSnapshot state(boolean ignitionOn, String... insideIds) {
        return new VehicleSnapshot("car-1", ignitionOn, Set.of(insideIds), null, 0, T);
    }

    private TripEvent event(TripEventType type) {
        return TripEvent.of("car-1", type, T);
    }

    private TripEvent geofence(TripEventType type, String id) {
        return new TripEvent("car-1", type, T, id);
    }

    // --- isAllowed ---

    @Test
    void 시동이_꺼져_있으면_주행을_시작할_수_있다() {
        assertThat(TripStateMachine.isAllowed(state(false), event(TRIP_START))).isTrue();
    }

    @Test
    void 시동이_켜져_있으면_다시_시작할_수_없다() {
        assertThat(TripStateMachine.isAllowed(state(true), event(TRIP_START))).isFalse();
    }

    @Test
    void 시동이_꺼져_있으면_종료할_수_없다() {
        assertThat(TripStateMachine.isAllowed(state(false), event(TRIP_END))).isFalse();
    }

    @Test
    void 주행_중_밖에서_주차장에_진입할_수_있다() {
        assertThat(TripStateMachine.isAllowed(state(true), geofence(GEOFENCE_ENTER, "p1"))).isTrue();
    }

    @Test
    void 이미_안에_있는_주차장에_다시_진입할_수_없다() {
        assertThat(TripStateMachine.isAllowed(state(true, "p1"), geofence(GEOFENCE_ENTER, "p1"))).isFalse();
    }

    @Test
    void 시동이_꺼져_있으면_진입할_수_없다() {
        assertThat(TripStateMachine.isAllowed(state(false), geofence(GEOFENCE_ENTER, "p1"))).isFalse();
    }

    @Test
    void 안에_있는_주차장에서만_나갈_수_있다() {
        assertThat(TripStateMachine.isAllowed(state(true), geofence(GEOFENCE_EXIT, "p1"))).isFalse();
    }

    @Test
    void 주차장_안에서_시동을_켜고_나갈_수_있다() {
        assertThat(TripStateMachine.isAllowed(state(true, "p1"), geofence(GEOFENCE_EXIT, "p1"))).isTrue();
    }

    @Test
    void 지오펜스_이벤트에_id가_없으면_허용하지_않는다() {
        assertThat(TripStateMachine.isAllowed(state(true), geofence(GEOFENCE_ENTER, null))).isFalse();
    }

    @Test
    void 다른_차량의_이벤트는_예외() {
        TripEvent other = TripEvent.of("car-2", TRIP_START, T);

        assertThatThrownBy(() -> TripStateMachine.isAllowed(state(false), other))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // --- apply ---

    @Test
    void 주차장_안에서_시동을_끄고_다시_켜도_주차장_상태는_유지된다() {
        VehicleSnapshot s = VehicleSnapshot.initial("car-1");

        s = TripStateMachine.apply(s, TripEvent.of("car-1", TRIP_START, T));
        s = TripStateMachine.apply(s, new TripEvent("car-1", GEOFENCE_ENTER, T.plusSeconds(60), "p1"));
        s = TripStateMachine.apply(s, TripEvent.of("car-1", TRIP_END, T.plusSeconds(120)));
        s = TripStateMachine.apply(s, TripEvent.of("car-1", TRIP_START, T.plusSeconds(3600)));

        assertThat(s.ignitionOn()).isTrue();
        assertThat(s.insideGeofenceIds()).containsExactly("p1");
    }

    @Test
    void 이탈하면_주차장_목록에서_빠지고_마지막_이벤트가_갱신된다() {
        VehicleSnapshot s = TripStateMachine.apply(state(true, "p1"), geofence(GEOFENCE_EXIT, "p1"));

        assertThat(s.insideGeofenceIds()).isEmpty();
        assertThat(s.lastEventType()).isEqualTo(GEOFENCE_EXIT);
        assertThat(s.lastRecordedAt()).isEqualTo(T);
    }

    @Test
    void 허용되지_않는_이벤트를_적용하면_예외() {
        assertThatThrownBy(() -> TripStateMachine.apply(state(false), event(TRIP_END)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void apply는_원래_상태를_바꾸지_않는다() {
        VehicleSnapshot before = state(true);

        TripStateMachine.apply(before, geofence(GEOFENCE_ENTER, "p1"));

        assertThat(before.insideGeofenceIds()).isEmpty();
    }
}