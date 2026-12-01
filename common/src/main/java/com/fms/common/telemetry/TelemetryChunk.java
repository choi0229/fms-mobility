package com.fms.common.telemetry;

import java.time.Instant;
import java.util.List;

/**
 * 단말기가 한 번에 보내는 데이터 묶음(최대 2분 분량).
 *
 * @param chunkSeq 차량별로 단조 증가하는 묶음 번호. 순서 판단과 멱등 처리의 기준이 된다.
 * @param sentAt   단말기가 보낸 시각. 이벤트 발생 시각(points/states의 recordedAt)과 구분한다.
 */
public record TelemetryChunk(
        String vehicleId,
        long chunkSeq,
        Protocol protocol,
        List<GpsPoint> points,
        List<VehicleState> states,
        Instant sentAt
) {
}
