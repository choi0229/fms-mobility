package com.fms.common.detect;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.telemetry.GpsPoint;
import com.fms.common.trip.TripEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static com.fms.common.geo.GeofenceFixtures.square;
import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;

class GeofenceDetectorTest {

    private static final Instant T = Instant.parse("2026-12-01T09:00:00Z");

    // p1: (37.5, 127.0) 중심, p2: p1과 일부 겹침.
    // 일부러 p2, p1 순서로 넣는다: 인덱스가 id 순 정렬을 빼면 겹친_주차장 진입 순서 테스트가 실패해야 한다
    private final BruteForceGeofenceIndex index = new BruteForceGeofenceIndex(List.of(
            square("p2", 37.5005, 127.0005, 0.001),
            square("p1", 37.5, 127.0, 0.001)));
    private final GeofenceDetector detector = new GeofenceDetector(index);

    private VehicleSnapshot state(boolean ignitionOn, String... insideIds) {
        return new VehicleSnapshot("car-1", ignitionOn, Set.of(insideIds), null, 0, T);
    }

    private GpsPoint at(double lat, double lon) {
        return new GpsPoint(lat, lon, 10, T);
    }

    @Test
    void 밖에서_안으로_들어오면_진입() {
        List<TripEvent> events = detector.onPoint(state(true), at(37.4995, 126.9995));

        assertThat(events).containsExactly(new TripEvent("car-1", GEOFENCE_ENTER, T, "p1"));
    }

    @Test
    void 계속_안에_있으면_이벤트가_없다() {
        assertThat(detector.onPoint(state(true, "p1"), at(37.4995, 126.9995))).isEmpty();
    }

    @Test
    void 안에서_밖으로_나가면_이탈() {
        List<TripEvent> events = detector.onPoint(state(true, "p1"), at(37.4, 127.0));

        assertThat(events).containsExactly(new TripEvent("car-1", GEOFENCE_EXIT, T, "p1"));
    }

    @Test
    void 시동이_꺼져_있으면_판단하지_않는다() {
        assertThat(detector.onPoint(state(false), at(37.4995, 126.9995))).isEmpty();
    }

    @Test
    void 겹친_주차장에_동시에_들어가면_ID_순으로_진입() {
        List<TripEvent> events = detector.onPoint(state(true), at(37.5003, 127.0003));

        assertThat(events).extracting(TripEvent::geofenceId).containsExactly("p1", "p2");
    }

    @Test
    void 같은_순간_이탈과_진입이_있으면_이탈이_먼저() {
        List<TripEvent> events = detector.onPoint(state(true, "p1"), at(37.5012, 127.0012));

        assertThat(events).extracting(TripEvent::type).containsExactly(GEOFENCE_EXIT, GEOFENCE_ENTER);
    }

    @Test
    void 경계_위의_점은_안으로_판정한다() {
        assertThat(index.containing(37.5, 127.001)).contains("p1");
    }
}