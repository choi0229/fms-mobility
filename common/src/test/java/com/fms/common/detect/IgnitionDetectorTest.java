package com.fms.common.detect;

import com.fms.common.telemetry.VehicleState;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;

class IgnitionDetectorTest {

    private static final Instant T = Instant.parse("2026-12-01T09:00:00Z");

    private final IgnitionDetector detector = new IgnitionDetector();
    private final VehicleSnapshot off = VehicleSnapshot.initial("car-1");

    @Test
    void 시동이_꺼진_상태에서_ON이_오면_주행_시작() {
        assertThat(detector.onState(off, new VehicleState(true, 80, T)))
                .hasValueSatisfying(e -> {
                    assertThat(e.type()).isEqualTo(TRIP_START);
                    assertThat(e.occurredAt()).isEqualTo(T);
                });
    }

    @Test
    void 시동_값이_같으면_이벤트가_없다() {
        assertThat(detector.onState(off, new VehicleState(false, 80, T))).isEmpty();
    }
}