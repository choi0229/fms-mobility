package com.fms.v2.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "v2.lock")
public record LockProperties(
        boolean enabled,
        Duration leaseTime,
        String redisAddress
) {
}
