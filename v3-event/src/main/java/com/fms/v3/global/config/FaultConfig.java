package com.fms.v3.global.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * 실험용 장애 주입 설정. 운영 동작에는 영향이 없다 (기본값 0).
 */
@Configuration
@EnableConfigurationProperties(FaultProperties.class)
public class FaultConfig {
}