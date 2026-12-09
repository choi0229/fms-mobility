package com.fms.simulator.chaos;

import com.fms.common.telemetry.TelemetryChunk;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

// 도착 시간 순으로 정렬된 전송 계획
public record ChaosPlan(List<Delivery> deliveries, List<TelemetryChunk> dropped) {

    public ChaosPlan {
        deliveries = List.copyOf(deliveries);
        dropped = List.copyOf(dropped);
    }

    /**
     * 실제로 순서가 뒤집힌 묶음 수: 같은 차량의 더 큰 번호가 이미 도착한 뒤에 온 묶음.
     * 실험 결과표에 "역순 도착 N건" 으로 함께 기록한다.
     */
    public int reorderedCount() {
        Map<String, Long> maxSeqSeen = new HashMap<>();
        int reordered = 0;
        for (Delivery delivery : deliveries) {
            String vehicleId = delivery.chunk().vehicleId();
            long seq = delivery.chunk().chunkSeq();
            Long max = maxSeqSeen.get(vehicleId);
            if (max != null && seq < max) {
                reordered++;
            } else {
                maxSeqSeen.put(vehicleId, seq);
            }
        }
        return reordered;
    }
}
