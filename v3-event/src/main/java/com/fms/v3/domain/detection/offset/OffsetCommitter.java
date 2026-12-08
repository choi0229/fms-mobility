package com.fms.v3.domain.detection.offset;

import com.fms.v3.global.config.OffsetProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;

/**
 * 안전 위치까지 오프셋을 커밋한다. 반드시 컨슈머 스레드(리스너, 리밸런스 리스너, 유휴 이벤트)에서 호출한다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OffsetCommitter {

    private final OffsetTracker tracker;
    private final OffsetProperties properties;

    // 커밋 주기가 된 파티션만 커밋한다. 레코드를 처리할 때마다 부른다.
    public void maybeCommit(Consumer<?, ?> consumer) {
        commit(consumer, consumer.assignment(), properties.commitInterval().toMillis());
    }

    // 주기와 상관없이 지금 커밋한다. 유휴, 파티션 반납 직전에 부른다.
    public void commitNow(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        commit(consumer, partitions, 0);
    }

    private void commit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions, long intervalMs) {
        long now = System.currentTimeMillis();
        Map<TopicPartition, OffsetAndMetadata> offsets = tracker.committable(partitions, now, intervalMs);
        if (offsets.isEmpty()) {
            return;
        }
        try {
            consumer.commitSync(offsets);
            tracker.markCommitted(offsets, now);
            log.debug("[commit] {}", offsets);
        } catch (CommitFailedException e) {
            // 그룹에서 쫓겨난 상태(좀비). 파티션은 곧 유실 처리되고 새 주인이 커밋 위치부터 다시 읽는다.
            log.warn("[commit] rejected, consumer is no longer in the group: {}", offsets.keySet());
        }
    }
}
