package com.fms.v3.domain.detection.offset;

import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.kafka.event.ListenerContainerPartitionIdleEvent;
import org.springframework.stereotype.Component;

import java.util.Set;

@Component
@RequiredArgsConstructor
public class IdleCommitListener {

    private final OrderingStrategy orderingStrategy;
    private final OffsetCommitter committer;

    @EventListener
    public void onIdle(ListenerContainerIdleEvent event) {
        Consumer<?, ?> consumer = event.getConsumer();
        orderingStrategy.onIdle(consumer.assignment());
        committer.commitNow(consumer, consumer.assignment());
    }

    // 파티션 하나가 idle-timeout 동안 레코드를 받지 못했을 때. 컨슈머 스레드에서 호출된다
    @EventListener
    public void onPartitionIdle(ListenerContainerPartitionIdleEvent event) {
        Consumer<?, ?> consumer = event.getConsumer();
        Set<TopicPartition> partition = Set.of(event.getTopicPartition());
        orderingStrategy.onIdle(partition);
        committer.commitNow(consumer, partition);
    }
}
