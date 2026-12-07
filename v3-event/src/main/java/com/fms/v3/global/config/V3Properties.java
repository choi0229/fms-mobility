package com.fms.v3.global.config;


import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param instanceId 처리 인스턴스 이름. 인스턴스별 처리량 측정에 쓴다
 * @param topic      텔레메트리 토픽 (key = vehicleId)
 * @param partitions 토픽 파티션 수. 동시에 처리할 수 있는 차량 그룹 수의 상한
 */
@ConfigurationProperties(prefix = "v3")
public record V3Properties(
        String instanceId,
        String topic,
        int partitions
) {
}
