package com.fms.common.verify;

import com.fms.common.trip.TripEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;

class SequenceVerifierTest {

    private static final Instant T0 = Instant.parse("2026-12-01T09:00:00Z");

    private final SequenceVerifier verifier = new SequenceVerifier();

    private final TripEvent start = TripEvent.of("car-1", TRIP_START, T0);
    private final TripEvent enter = new TripEvent("car-1", GEOFENCE_ENTER, T0.plusSeconds(600), "parking-1");
    private final TripEvent end = TripEvent.of("car-1", TRIP_END, T0.plusSeconds(660));

    private final List<TripEvent> expected = List.of(start, enter, end);
    private final TripEvent start2 = TripEvent.of("car-1", TRIP_START, T0.plusSeconds(3600));
    private final TripEvent exit2 = new TripEvent("car-1", GEOFENCE_EXIT, T0.plusSeconds(3610), "parking-1");
    private final TripEvent end2 = TripEvent.of("car-1", TRIP_END, T0.plusSeconds(4000));

    private final List<TripEvent> twoTrips = List.of(start, enter, end, start2, exit2, end2);

    @Test
    void 정답이_두_트립이면_트립_수는_2다() {
        VerificationResult result = verifier.verify(twoTrips, twoTrips);

        assertThat(result.expectedTrips()).isEqualTo(2);
        assertThat(result.tripExactMatchRate()).isEqualTo(1.0);
    }

    @Test
    void 이벤트_하나만_빠져도_그_트립은_불일치다() {
        VerificationResult result = verifier.verify(twoTrips, List.of(start, enter, end, start2, end2));

        assertThat(result.perfectTrips()).isEqualTo(1);
        assertThat(result.tripExactMatchRate()).isEqualTo(0.5);
    }

    @Test
    void 트립_안의_순서가_바뀌면_불일치다() {
        VerificationResult result = verifier.verify(twoTrips, List.of(start, end, enter, start2, exit2, end2));

        assertThat(result.perfectTrips()).isEqualTo(1);
    }

    @Test
    void 트립_안의_오탐은_불일치이고_정밀도를_낮춘다() {
        TripEvent ghost = new TripEvent("car-1", GEOFENCE_EXIT, T0.plusSeconds(30), "parking-9");

        VerificationResult result = verifier.verify(twoTrips, List.of(start, ghost, enter, end, start2, exit2, end2));

        assertThat(result.perfectTrips()).isEqualTo(1);
        assertThat(result.precision()).isEqualTo(6.0 / 7);
        assertThat(result.recall()).isEqualTo(1.0);
    }

    @Test
    void 끝나지_않은_마지막_트립도_트립으로_센다() {
        VerificationResult result = verifier.verify(List.of(start, enter), List.of(start, enter));

        assertThat(result.expectedTrips()).isEqualTo(1);
        assertThat(result.perfectTrips()).isEqualTo(1);
    }


    @Test
    void 정답과_같으면_오류가_없다() {
        VerificationResult result = verifier.verify(expected, List.of(start, enter, end));

        assertThat(result.isPerfect()).isTrue();
    }

    @Test
    void 빠진_이벤트를_센다() {
        VerificationResult result = verifier.verify(expected, List.of(start, end));

        assertThat(result.missing()).isEqualTo(1);
    }

    @Test
    void 중복_발행된_이벤트를_센다() {
        VerificationResult result = verifier.verify(expected, List.of(start, enter, enter, end));

        assertThat(result.duplicated()).isEqualTo(1);
    }

    @Test
    void 순서가_뒤바뀐_이벤트를_찾는다() {
        VerificationResult result = verifier.verify(expected, List.of(start, end, enter));

        assertThat(result.outOfOrder()).isGreaterThan(0);
    }

    @Test
    void 정답에_없는_이벤트는_오탐으로_센다() {
        TripEvent ghost = new TripEvent("car-1", GEOFENCE_EXIT, T0.plusSeconds(30), "parking-9");

        VerificationResult result = verifier.verify(expected, List.of(start, ghost, enter, end));

        assertThat(result.unexpected()).isEqualTo(1);
    }

    @Test
    void 차량이_달라도_각자의_순서만_본다() {
        TripEvent otherStart = TripEvent.of("car-2", TRIP_START, T0.plusSeconds(1));

        VerificationResult result = verifier.verify(
                List.of(start, otherStart, enter, end),
                List.of(otherStart, start, enter, end)
        );

        assertThat(result.isPerfect()).isTrue();
    }
}
