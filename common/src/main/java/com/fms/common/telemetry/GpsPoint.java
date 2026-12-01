package com.fms.common.telemetry;

import java.time.Instant;

/** 이동 데이터 한 점. 1초 주기로 들어온다고 가정한다. */
public record GpsPoint(
        double lat,
        double lon,
        double speedKmh,
        Instant recordedAt
) {
}
