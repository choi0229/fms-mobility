package com.fms.v3.domain.detection.offset;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class IdleCommitListener {

    private final OffsetCommitter committer;

    @EventListener
    public void onIdle(ListenerContainerIdleEvent event) {
        Consumer<?, ?> consumer = event.getConsumer();
        committer.commitNow(consumer, consumer.assignment());
    }
}
