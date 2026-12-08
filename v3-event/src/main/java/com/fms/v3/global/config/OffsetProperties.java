package com.fms.v3.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param commitInterval 오프셋 커밋 최소 간격. 짧을수록 장애 시 재전달이 줄고, 커밋 요청은 늘어난다.
 */
@ConfigurationProperties(prefix = "v3.offset")
public record OffsetProperties(Duration commitInterval) {
}
