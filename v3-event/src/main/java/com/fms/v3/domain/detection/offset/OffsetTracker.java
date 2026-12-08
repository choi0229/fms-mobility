package com.fms.v3.domain.detection.offset;

import com.fms.v3.global.config.V3Properties;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 파티션별 처리 완료 위치를 추적한다.
 * 맵 자체는 여러 컨슈머 스레드가 공유하지만, 파티션 하나의 상태는 그 파티션을 맡은 스레드만 건드린다.
 */
@Component
@RequiredArgsConstructor
public class OffsetTracker {

    private final V3Properties properties;
    private final Map<Integer, PartitionOffsets> partitions = new ConcurrentHashMap<>();

    public void received(int partition, long offset) {
        partitions.computeIfAbsent(partition, p -> new PartitionOffsets()).received(offset);
    }

    public void completed(int partition, long offset) {
        PartitionOffsets state = partitions.get(partition);
        if (state != null) {
            state.completed(offset);
        }
    }

    // 주어진 파티션 중 커밋 주기가 됐고 전진한 것만 골라 커밋할 위치를 돌려준다.
    public Map<TopicPartition, OffsetAndMetadata> committable(Collection<TopicPartition> assigned, long nowMs, long intervalMs) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition tp : assigned) {
            PartitionOffsets state = partitions.get(tp.partition());
            if (state != null && state.hasProgress() && state.due(nowMs, intervalMs)) {
                offsets.put(tp, new OffsetAndMetadata(state.safePosition()));
            }
        }
        return offsets;
    }

    public void markCommitted(Map<TopicPartition, OffsetAndMetadata> offsets, long nowMs) {
        offsets.forEach((tp, om) -> {
            PartitionOffsets state = partitions.get(tp.partition());
            if (state != null) {
                state.markCommitted(om.offset(), nowMs);
            }
        });
    }

    // 반납·유실·새 할당 시 이전 상태를 버린다. 남은 미완료 레코드는 커밋 위치부터 다시 읽힌다.
    public void reset(Collection<TopicPartition> tps) {
        tps.forEach(tp -> partitions.remove(tp.partition()));
    }

    public int inFlight(int partition) {
        PartitionOffsets state = partitions.get(partition);
        return state == null ? 0 : state.inFlightCount();
    }

    public TopicPartition topicPartition(int partition) {
        return new TopicPartition(properties.topic(), partition);
    }
}
