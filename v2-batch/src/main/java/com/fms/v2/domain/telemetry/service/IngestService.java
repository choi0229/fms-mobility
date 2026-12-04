package com.fms.v2.domain.telemetry.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.telemetry.VehicleState;
import com.fms.support.global.exception.DomainException;
import com.fms.support.global.exception.DomainExceptionCode;
import com.fms.v2.domain.telemetry.repository.TelemetryChunkRecordRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.stream.Stream;

/**
 * v2 수신: 탐지하지 않고 저장만 한다. 탐지는 DetectionJob(2단계)이 발생 시각 순서대로 한다.
 * 같은 묶음이 다시 오면 무시한다(멱등 수신).
 */
@Service
@RequiredArgsConstructor
public class IngestService {

    private final TelemetryChunkRecordRepository chunkRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public boolean receive(TelemetryChunk chunk) {
        Instant first = recordedTimes(chunk).min(Instant::compareTo)
                .orElseThrow(() -> new DomainException(DomainExceptionCode.INVALID_TELEMETRY));
        Instant last = recordedTimes(chunk).max(Instant::compareTo).orElseThrow();

        int inserted = chunkRepository.insertIgnoringDuplicate(
                chunk.vehicleId(), chunk.chunkSeq(), first, last, toJson(chunk)
        );
        return inserted == 1;
    }

    private Stream<Instant> recordedTimes(TelemetryChunk chunk) {
        return Stream.concat(
                chunk.points().stream().map(GpsPoint::recordedAt),
                chunk.states().stream().map(VehicleState::recordedAt)
        );
    }

    private String toJson(TelemetryChunk chunk) {
        try {
            return objectMapper.writeValueAsString(chunk);
        } catch (JsonProcessingException e) {
            throw new DomainException(DomainExceptionCode.JSON_PROCESSING_ERROR);
        }
    }
}
