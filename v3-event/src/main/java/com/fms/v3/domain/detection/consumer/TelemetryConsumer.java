package com.fms.v3.domain.detection.consumer;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.support.global.exception.DomainException;
import com.fms.v3.domain.detection.dlq.DeadLetterService;
import com.fms.v3.domain.detection.dlq.VehicleHoldRegistry;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.offset.OffsetCommitter;
import com.fms.v3.domain.detection.offset.OffsetTracker;
import com.fms.v3.domain.detection.ordering.OrderingStrategy;
import com.fms.v3.global.util.JsonConverter;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * telemetry 토픽 컨슈머. 역직렬화만 하고, 언제·어떤 순서로 처리할지는 OrderingStrategy가 정한다.
 * 파티션 하나는 한 번에 한 스레드만 읽으므로 같은 차량(같은 key)은 보낸 순서대로 전략에 들어간다.
 */
@Component
@RequiredArgsConstructor
public class TelemetryConsumer {

    private final OrderingStrategy orderingStrategy;
    private final OffsetTracker offsetTracker;
    private final OffsetCommitter offsetCommitter;
    private final JsonConverter json;
    private final DeadLetterService deadLetterService;
    private final VehicleHoldRegistry holdRegistry;

    @KafkaListener(topics = "${v3.topic}", groupId = "${spring.application.name}")
    public void onMessage(ConsumerRecord<String, String> record, Consumer<?,?> consumer) {
        offsetTracker.received(record.partition(), record.offset());
        TelemetryChunk chunk;
        try {
            chunk = json.read(record.value(), TelemetryChunk.class);
        } catch (DomainException e) {
            // 몇 번을 다시 읽어도 실패한다. DLQ로 보내고 그 차량(key)을 보류한 뒤 지나간다
            deadLetterService.unreadable(record.key(), record.value(), record.partition(), record.offset(), e);
            if (record.key() != null) {
                holdRegistry.markHeld(record.key());
            }
            offsetTracker.completed(record.partition(), record.offset());
            offsetCommitter.maybeCommit(consumer);
            return;
        }
        ChunkMeta meta = ChunkMeta.of(record.partition(), record.offset(), Instant.ofEpochMilli(record.timestamp()), chunk);
        orderingStrategy.onChunk(chunk, meta);
        offsetCommitter.maybeCommit(consumer);
    }
}
