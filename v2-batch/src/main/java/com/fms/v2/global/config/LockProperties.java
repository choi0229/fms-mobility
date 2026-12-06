package com.fms.v2.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param enabled      분산락 사용 여부. false면 락 없이 실행 (다중 인스턴스 경쟁 재현용)
 * @param waitTime     락 대기 시간. 0이면 못 잡은 차량을 바로 건너뛴다
 * @param leaseTime    락 자동 해제 시간. 처리 중 인스턴스가 죽어도 이 시간이 지나면 풀린다
 * @param redisAddress Redisson 접속 주소
 */
@ConfigurationProperties(prefix = "v2.lock")
public record LockProperties(
        boolean enabled,
        Duration waitTime,
        Duration leaseTime,
        String redisAddress
) {
}
