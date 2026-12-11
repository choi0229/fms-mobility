package com.fms.v3.domain.detection.offset;

import com.fms.v3.domain.detection.dlq.VehicleHoldRegistry;
import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

@Slf4j
@Component
@RequiredArgsConstructor
public class OffsetRebalanceListener implements ConsumerAwareRebalanceListener {

    private final OffsetTracker tracker;
    private final OffsetCommitter committer;
    private final OrderingStrategy orderingStrategy;
    private final VehicleHoldRegistry holdRegistry;

    // 정상 반납: 넘기기 전에 안전 위치까지 커밋해서 새 주인의 재처리를 줄인다.
    @Override
    public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        committer.commitNow(consumer, partitions);
        orderingStrategy.onPartitionsReset(partitions);
        tracker.reset(partitions);
        log.info("[rebalance] revoked {}", partitions);
    }

    // 유실(그룹에서 쫓겨남): 커밋할 권한이 없으니 상태만 버린다.
    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        orderingStrategy.onPartitionsReset(partitions);
        tracker.reset(partitions);
        log.info("[rebalance] lost {}", partitions);
    }

    // 새 할당: 예전에 맡았던 파티션이 돌아와도 이전 상태를 쓰지 않는다.
    // cooperative에서는 계속 맡는 파티션의 상태가 남으므로, 리밸런스로 멈춘 시간을 그 파티션들의 대기에서 뺀다
    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        orderingStrategy.onPartitionsReset(partitions);
        tracker.reset(partitions);
        holdRegistry.clear();   // 새로 맡은 차량의 보류 여부는 DB에서 다시 읽는다
        Set<TopicPartition> retained = new HashSet<>(consumer.assignment());
        retained.removeAll(partitions);
        orderingStrategy.onRebalanceCompleted(retained);
    }
}
