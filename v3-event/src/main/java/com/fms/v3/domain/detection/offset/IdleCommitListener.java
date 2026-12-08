package com.fms.v3.domain.detection.offset;

import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.stereotype.Component;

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
}
