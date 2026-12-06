package com.fms.v2.domain.detection.lock;

public interface VehicleLock {

    /**
     * 차량 락을 잡으면 task를 실행하고 true를 반환한다.
     * 다른 인스턴스가 처리 중이면 실행하지 않고 false를 반환한다.
     */
    boolean tryRun(String vehicleId, Runnable task);
}
