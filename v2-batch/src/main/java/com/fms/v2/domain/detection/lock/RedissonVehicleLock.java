package com.fms.v2.domain.detection.lock;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@RequiredArgsConstructor
@FieldDefaults(level = AccessLevel.PRIVATE)
public class RedissonVehicleLock implements VehicleLock{

    static final String KEY_PREFIX = "v2:lock:vehicle:";

    final RedissonClient redissonClient;
    final Duration waitTime;
    final Duration leaseTime;

    @Override
    public boolean tryRun(String vehicleId, Runnable task) {
        RLock lock = redissonClient.getLock(KEY_PREFIX + vehicleId);
        boolean acquired;
        try {
            acquired = lock.tryLock(waitTime.toMillis(), leaseTime.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (!acquired) {
            return false;
        }
        try {
            task.run();
            return true;
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
