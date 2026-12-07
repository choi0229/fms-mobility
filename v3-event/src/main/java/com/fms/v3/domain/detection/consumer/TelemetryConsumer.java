package com.fms.v3.domain.detection.consumer;

import com.fms.common.telemetry.TelemetryChunk;
import com.fms.v3.domain.detection.entity.ChunkMeta;
import com.fms.v3.domain.detection.service.ChunkProcessor;
import com.fms.v3.domain.detection.service.ProcessOutcome;
import com.fms.v3.global.util.JsonConverter;
import com.fms.v3.global.util.ProcessingStats;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * telemetry 토픽 컨슈머. 파티션 하나는 한 번에 한 스레드만 읽으므로
 * 같은 차량(같은 key)의 묶음은 보낸 순서대로, 하나씩 처리된다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TelemetryConsumer {

    private final ChunkProcessor processor;
    private final JsonConverter json;
    private final ProcessingStats processingStats;

    @KafkaListener(topics = "${v3.topic}", groupId = "${spring.application.name}")
    public void onMessage(ConsumerRecord<String, String> record) {
        TelemetryChunk chunk = json.read(record.value(), TelemetryChunk.class);
        ChunkMeta meta = new ChunkMeta(record.partition(), record.offset(), Instant.ofEpochMilli(record.timestamp()));
        ProcessOutcome outcome = processor.process(chunk, meta);
        if (outcome == ProcessOutcome.DUPLICATE) {
            processingStats.duplicateSkipped();
            log.info("[dedup] skip {}#{} partition={} offset={}",
                    chunk.vehicleId(), chunk.chunkSeq(), record.partition(), record.offset());
        }
    }
}
