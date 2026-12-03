package com.fms.v1.domain.telemetry.controller;

import com.fms.common.trip.TripEvent;
import com.fms.support.global.response.ApiResponse;
import com.fms.v1.domain.telemetry.repository.TripEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

// 실험용: 탐지 결과 조회와 초기화 시뮬레이터의 --mode=experiment 가 호출한다.
@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {

    private final TripEventRepository tripEventRepository;

    @GetMapping("/events")
    public ApiResponse<List<TripEvent>> events() {
        return ApiResponse.ok(tripEventRepository.findAll());
    }

    @DeleteMapping("/reset")
    public ApiResponse<Void> reset() {
        tripEventRepository.deleteAllV1Keys();
        return ApiResponse.ok();
    }
}
