package com.fms.v2.domain.telemetry.controller;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.support.global.exception.DomainException;
import com.fms.support.global.exception.DomainExceptionCode;
import com.fms.support.global.response.ApiResponse;
import com.fms.v2.domain.telemetry.service.IngestService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/telemetry")
@RequiredArgsConstructor
public class TelemetryController {

    private final IngestService ingestService;

    @PostMapping
    public ApiResponse<Void> receive(@RequestBody TelemetryChunk chunk) {
        if (chunk.vehicleId() == null || chunk.vehicleId().isBlank()) {
            throw new DomainException(DomainExceptionCode.VEHICLE_ID_REQUIRED);
        }
        ingestService.receive(chunk);
        return ApiResponse.ok();
    }
}
