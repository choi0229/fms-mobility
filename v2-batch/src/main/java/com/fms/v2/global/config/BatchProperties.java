package com.fms.v2.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param intervalMs       배치 실행 간격 (벽시계, ms)
 * @param allowedLateness  허용 지연 (이벤트 시간). 워터마크 = 받은 데이터 중 가장 늦은 시각 − 허용 지연
 */
@ConfigurationProperties(prefix = "v2.batch")
public record BatchProperties(
        long intervalMs,
        Duration allowedLateness,
        String instanceId
) {
}