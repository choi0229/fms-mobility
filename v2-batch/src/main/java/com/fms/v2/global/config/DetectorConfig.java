package com.fms.v2.global.config;

import com.fms.common.detect.EventDetector;
import com.fms.common.detect.GeofenceDetector;
import com.fms.common.detect.IgnitionDetector;
import com.fms.common.detect.TripEventDetector;
import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.ParkingLot;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DetectorConfig {

    // 시뮬레이터와 같은 주차장(ParkingLot.defaults())으로 판정해야 정답과 비교할 수 있다.
    @Bean
    public EventDetector eventDetector() {
        BruteForceGeofenceIndex index = new BruteForceGeofenceIndex(
                ParkingLot.defaults().stream().map(ParkingLot::toGeofence).toList());
        return new TripEventDetector(new IgnitionDetector(), new GeofenceDetector(index));
    }
}