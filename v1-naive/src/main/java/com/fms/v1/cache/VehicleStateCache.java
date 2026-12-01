package com.fms.v1.cache;

import com.fms.common.detect.VehicleSnapshot;

/** 차량별 직전 상태 캐시(Redis). TODO: RedisTemplate 또는 StringRedisTemplate + JSON으로 구현. */
public interface VehicleStateCache {

    VehicleSnapshot get(String vehicleId);

    void put(VehicleSnapshot snapshot);
}
