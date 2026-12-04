package com.fms.v1.domain.telemetry.service;

import com.fms.common.trip.TripEvent;
import com.fms.v1.domain.telemetry.repository.TripEventRepository;
import com.fms.v1.domain.telemetry.repository.VehicleStateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;

/** 실험용 관리 기능: 탐지 결과 조회, 초기화 */
@Service
@RequiredArgsConstructor
public class AdminService {

    private final TripEventRepository tripEventRepository;
    private final VehicleStateRepository vehicleStateRepository;

    public List<TripEvent> events() {
        return tripEventRepository.findAll();
    }

    public void reset() {
        tripEventRepository.deleteAll();
        vehicleStateRepository.deleteAll();
    }
}