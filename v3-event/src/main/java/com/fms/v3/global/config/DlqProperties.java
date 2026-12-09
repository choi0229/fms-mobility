package com.fms.v3.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param topic       DLQ 토픽 (key = vehicleId, value = 원본 묶음 JSON, 헤더 = 이유·오류·원래 위치)
 * @param maxAttempts 묶음 탓인 실패를 몇 번 시도한 뒤 DLQ로 보낼지. DB·연결 장애는 횟수 없이 재시도한다
 */
@ConfigurationProperties(prefix = "v3.dlq")
public record DlqProperties(String topic, int maxAttempts) {
}
