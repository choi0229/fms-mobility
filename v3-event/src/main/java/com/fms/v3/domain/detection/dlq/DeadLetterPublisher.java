package com.fms.v3.domain.detection.dlq;

import com.fms.v3.global.config.DlqProperties;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * DLQ로 보낸다. 브로커가 받은 것을 확인할 때까지 기다린다.
 * 확인 전에 원래 레코드를 완료로 표시하면, 커밋된 뒤 DLQ 전송이 실패했을 때 묶음이 사라진다.
 */
@Component
@RequiredArgsConstructor
public class DeadLetterPublisher {

    private static final long SEND_TIMEOUT_MS = 10_000;

    private final KafkaTemplate<String,String> kafkaTemplate;
    private final DlqProperties properties;

    public void send(String vehicleId, String payload, DeadLetterReason reason, String error, int partition, long offset) {
        ProducerRecord<String, String> record = new ProducerRecord<>(properties.topic(), vehicleId, payload);
        record.headers().add("dlq-reason", bytes(reason.name()));
        record.headers().add("dlq-error", bytes(error));
        record.headers().add("dlq-source", bytes(partition + "@" + offset));
        try {
            kafkaTemplate.send(record).get(SEND_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("DLQ send interrupted", e);
        } catch (ExecutionException | TimeoutException e) {
            // 예외가 리스너까지 올라가 파티션째 재시도된다 (DLQ를 못 보내는 것도 인프라 장애)
            throw new IllegalStateException("DLQ send failed", e);
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
