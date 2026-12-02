package com.fms.common.detect;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.telemetry.VehicleState;
import com.fms.common.trip.TripEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static com.fms.common.geo.GeofenceFixtures.square;
import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TripEventDetectorTest {

    private static final Instant T = Instant.parse("2026-12-01T09:00:00Z");

    private final TripEventDetector detector = new TripEventDetector(new IgnitionDetector(), new GeofenceDetector(new BruteForceGeofenceIndex(List.of(square("p1", 37.5, 127.0, 0.001)))));
    private final VehicleSnapshot initial = VehicleSnapshot.initial("car-1");

    private VehicleState state(boolean on, int sec) {
        return new VehicleState(on, 80, T.plusSeconds(sec));
    }

    private GpsPoint point(int sec) {
        return new GpsPoint(37.5, 127.0, 30, T.plusSeconds(sec));
    }

    private TelemetryChunk chunk(long seq, List<GpsPoint> points, List<VehicleState> states) {
        return new TelemetryChunk("car-1", seq, Protocol.PROTOCOL_A, points, states, T.plusSeconds(999));
    }

    private GpsPoint outside(int sec) {
        return new GpsPoint(37.4, 127.0, 30, T.plusSeconds(sec));
    }

    @Test
    void 묶음_안의_시동_변화만큼_이벤트가_나온다() {
        DetectionResult result = detector.detect(initial,
                chunk(0, List.of(), List.of(state(true, 0), state(true, 60), state(false, 120))));

        assertThat(result.events()).containsExactly(
                TripEvent.of("car-1", TRIP_START, T),
                TripEvent.of("car-1", TRIP_END, T.plusSeconds(120)));
    }

    @Test
    void 묶음_안의_순서가_섞여_있어도_시각순으로_처리한다() {
        DetectionResult result = detector.detect(initial,
                chunk(0, List.of(), List.of(state(false, 120), state(true, 0))));

        assertThat(result.events()).extracting(TripEvent::type).containsExactly(TRIP_START, TRIP_END);
    }

    @Test
    void 한_묶음에서_시동이_여러_번_바뀌어도_모두_탐지한다() {
        DetectionResult result = detector.detect(initial,
                chunk(3, List.of(outside(200)), List.of(state(true, 0), state(false, 60), state(true, 120))));

        assertThat(result.events()).extracting(TripEvent::type).containsExactly(TRIP_START, TRIP_END, TRIP_START);
        assertThat(result.nextSnapshot().ignitionOn()).isTrue();
        assertThat(result.nextSnapshot().lastEventType()).isEqualTo(TRIP_START);
    }

    @Test
    void 처리한_묶음_번호와_가장_늦은_데이터_시각을_기록한다() {
        DetectionResult result = detector.detect(initial,
                chunk(3, List.of(outside(200)), List.of(state(true, 0))));

        assertThat(result.nextSnapshot().lastChunkSeq()).isEqualTo(3);
        assertThat(result.nextSnapshot().lastRecordedAt()).isEqualTo(T.plusSeconds(200));
    }

    @Test
    void 늦게_온_옛_묶음도_그대로_처리한다_순서_보장은_파이프라인의_책임() {
        VehicleSnapshot driving = new VehicleSnapshot("car-1", true, Set.of(), TRIP_START, 5, T.plusSeconds(100));

        DetectionResult result = detector.detect(driving, chunk(4, List.of(), List.of(state(false, 50))));

        assertThat(result.events()).containsExactly(TripEvent.of("car-1", TRIP_END, T.plusSeconds(50)));
        assertThat(result.nextSnapshot().lastRecordedAt()).isEqualTo(T.plusSeconds(100));
    }

    @Test
    void 다른_차량의_묶음은_예외() {
        assertThatThrownBy(() -> detector.detect(VehicleSnapshot.initial("car-2"), chunk(0, List.of(), List.of())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void 같은_묶음_안의_시동과_진입을_시간순으로_판정한다() {
        // 09:00 시동 ON → 09:05 주차장 진입 → 09:06 시동 OFF
        DetectionResult result = detector.detect(initial, chunk(0,
                List.of(outside(10), point(300), point(360)),
                List.of(state(true, 0), state(false, 360))));

        assertThat(result.events()).extracting(TripEvent::type)
                .containsExactly(TRIP_START, GEOFENCE_ENTER, TRIP_END);
        assertThat(result.nextSnapshot().insideGeofenceIds()).containsExactly("p1");
    }

    @Test
    void 시동_전의_위치는_무시한다() {
        DetectionResult result = detector.detect(initial, chunk(0, List.of(point(0)), List.of()));

        assertThat(result.events()).isEmpty();
    }
}