package com.fms.simulator.emitter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fms.common.telemetry.TelemetryChunk;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 묶음을 key = vehicleId로 Kafka에 보낸다. 같은 차량은 같은 파티션에 보낸 순서대로 쌓인다.
 * 전송 완료(브로커 기록)까지 기다려 실패를 예외로 알린다.
 */
public class KafkaEmitter implements Emitter{

    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topic;

    public KafkaEmitter(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper, String topic){
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.topic = topic;
    }

    @Override
    public void emit(TelemetryChunk chunk) {
        try {
            String payload = objectMapper.writeValueAsString(chunk);
            kafkaTemplate.send(topic, chunk.vehicleId(), payload)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (JsonProcessingException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Kafka 전송 실패: " + chunk.vehicleId() + "#" + chunk.chunkSeq(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Kafka 전송 중단", e);
        }
    }
}
