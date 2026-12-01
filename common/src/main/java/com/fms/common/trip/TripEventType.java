package com.fms.common.trip;

/** 1차 범위는 시동과 주차장(지오펜스)만 다룬다. 상태 이벤트(주유량 등)는 나중에 추가한다. */
public enum TripEventType {
    TRIP_START,
    GEOFENCE_ENTER,
    GEOFENCE_EXIT,
    TRIP_END
}
