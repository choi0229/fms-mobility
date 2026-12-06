package com.fms.v2.domain.telemetry.controller;

import com.fms.common.trip.TripEvent;
import com.fms.support.global.response.ApiResponse;
import com.fms.v2.domain.detection.service.BatchResult;
import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import com.fms.v2.domain.telemetry.service.AdminService;
import com.fms.v2.global.enums.ChunkStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

// 실험용: 초기화. 이벤트 조회(/events)와 남은 묶음 처리(/flush)는 배치 탐지 단계에서 추가한다.
@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {

    private final AdminService adminService;

    @DeleteMapping("/reset")
    public ApiResponse<Void> reset() {
        adminService.reset();
        return ApiResponse.ok();
    }

    @GetMapping("/events")
    public ApiResponse<List<TripEvent>> events() {
        return ApiResponse.ok(adminService.events());
    }

    @PostMapping("/flush")
    public ApiResponse<BatchResult> flush() {
        return ApiResponse.ok(adminService.flush());
    }

    @GetMapping("/stats")
    public ApiResponse<AdminService.Stats> stats() {
        return ApiResponse.ok(adminService.stats());
    }
}
