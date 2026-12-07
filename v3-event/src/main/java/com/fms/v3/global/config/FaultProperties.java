package com.fms.v3.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * 실험용 장애 주입. 기본값(0)이면 아무 일도 하지 않는다.
 * pauseAtCount: 이 프로세스가 N번째로 존재 검사를 통과한 청크에서 한 번 멈춘다.
 */
@ConfigurationProperties(prefix = "v3.fault")
public record FaultProperties(long pauseAtCount, Duration pauseDuration) {
}
