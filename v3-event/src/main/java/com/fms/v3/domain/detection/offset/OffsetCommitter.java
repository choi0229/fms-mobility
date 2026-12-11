package com.fms.v3.domain.detection.offset;

import com.fms.v3.global.config.OffsetProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 안전 위치까지 오프셋을 커밋한다. 반드시 컨슈머 스레드(리스너, 리밸런스 리스너, 유휴 이벤트)에서 호출한다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OffsetCommitter {

    private final OffsetTracker tracker;
    private final OffsetProperties properties;

    // 리밸런스 중 커밋이 거절된 컨슈머는 커밋 주기만큼 다음 주기 커밋을 미룬다 (레코드마다 다시 시도하지 않게)
    private final Map<Consumer<?, ?>, Long> retryAfterMs = new ConcurrentHashMap<>();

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
        // 주기 커밋만 미룬다. 반납·유휴 때의 즉시 커밋(intervalMs = 0)은 그대로 시도한다
        if (intervalMs > 0 && now < retryAfterMs.getOrDefault(consumer, 0L)) {
            return;
        }
        Map<TopicPartition, OffsetAndMetadata> offsets = tracker.committable(partitions, now, intervalMs);
        if (offsets.isEmpty()) {
            return;
        }
        try {
            consumer.commitSync(offsets);
            tracker.markCommitted(offsets, now);
            retryAfterMs.remove(consumer);
            log.debug("[commit] {}", offsets);
        } catch (RebalanceInProgressException e) {
            // cooperative: 리밸런스 중에도 남는 파티션은 계속 처리하는데, 그동안 커밋은 거절된다.
            // 커밋 위치는 tracker에 그대로 남아 있으므로 리밸런스가 끝난 뒤 다음 커밋이 같은 위치를 커밋한다
            retryAfterMs.put(consumer, now + properties.commitInterval().toMillis());
            log.info("[commit] deferred, rebalance in progress: {}", offsets.keySet());
        } catch (CommitFailedException e) {
            // 그룹에서 쫓겨난 상태(좀비). 파티션은 곧 유실 처리되고 새 주인이 커밋 위치부터 다시 읽는다.
            log.warn("[commit] rejected, consumer is no longer in the group: {}", offsets.keySet());
        }
    }
}
