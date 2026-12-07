package com.fms.v3.domain.admin.controller;

import com.fms.common.trip.TripEvent;
import com.fms.support.global.response.ApiResponse;
import com.fms.v3.domain.admin.service.AdminService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {

    private final AdminService adminService;

    @GetMapping("/events")
    public ApiResponse<List<TripEvent>> events(){
        return ApiResponse.ok(adminService.events());
    }

    @GetMapping("/stats")
    public ApiResponse<AdminService.Stats> stats(){
        return ApiResponse.ok(adminService.stats());
    }

    @DeleteMapping("/reset")
    public ApiResponse<Void> reset(){
        adminService.reset();
        return ApiResponse.ok();
    }
}
