package com.fms.v1.domain.telemetry.controller;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.support.global.exception.DomainException;
import com.fms.support.global.exception.DomainExceptionCode;
import com.fms.support.global.response.ApiResponse;
import com.fms.v1.domain.telemetry.service.TelemetryService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/telemetry")
@RequiredArgsConstructor
public class TelemetryController {

    private final TelemetryService telemetryService;

    @PostMapping
    public ApiResponse<Void> receive(@RequestBody TelemetryChunk chunk) {
        if (chunk.vehicleId() == null || chunk.vehicleId().isBlank()) {
            throw new DomainException(DomainExceptionCode.VEHICLE_ID_REQUIRED);
        }
        telemetryService.receive(chunk);
        return ApiResponse.ok();
    }
}
