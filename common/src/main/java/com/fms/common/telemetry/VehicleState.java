package com.fms.common.telemetry;

import java.time.Instant;

/** 상태 데이터 한 점. 이동 데이터보다 드물게(예: 1분 주기) 들어온다고 가정한다. */
public record VehicleState(
        boolean ignitionOn,
        double fuelLevelPercent,
        Instant recordedAt
) {
}
