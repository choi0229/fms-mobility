package com.fms.v2.domain.detection.lock;

public class NoOpVehicleLock implements VehicleLock{

    @Override
    public boolean tryRun(String vehicleId, Runnable task) {
        task.run();
        return true;
    }
}
