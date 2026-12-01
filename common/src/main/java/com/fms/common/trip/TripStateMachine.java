package com.fms.common.trip;

/**
 * 어떤 이벤트 뒤에 어떤 이벤트가 올 수 있는지 정의한다.
 * 탐지기(발행 전 검사)와 SequenceVerifier(사후 채점)가 같은 규칙을 쓴다.
 *
 * TODO(직접 구현):
 *  - 첫 이벤트(previous == null)로 허용되는 것은?
 *  - 주차장 안에서 시동을 끄면 GEOFENCE_ENTER 다음에 바로 TRIP_END가 올 수 있다. 다음 트립은 주차장 안에서 시작될 수도 있다.
 *    이때 GEOFENCE_EXIT는 어디에 와야 할까? 규칙을 정하고 테스트로 남기자.
 *  - 여러 주차장을 겹쳐 지나가는 경우(geofenceId가 다른 ENTER가 연속)는 허용할까?
 */
public final class TripStateMachine {

    private TripStateMachine() {
    }

    public static boolean isAllowed(TripEventType previous, TripEventType next) {
        throw new UnsupportedOperationException("TODO: 전이 규칙 구현");
    }
}
