package com.fms.common.detect;

import com.fms.common.trip.TripEvent;

import java.util.List;

/** 탐지 결과: 새로 발행할 이벤트들 + 갱신된 차량 상태. */
public record DetectionResult(
        List<TripEvent> events,
        VehicleSnapshot nextSnapshot
) {
}
