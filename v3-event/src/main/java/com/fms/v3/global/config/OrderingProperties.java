package com.fms.v3.global.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * @param mode            partition(v3-A) | watermark(v3-B) | sequence(v3-B 비교군) | hybrid(sequence + 워터마크 포기)
 * @param allowedLateness watermark·hybrid: 워터마크 = 파티션에서 본 가장 늦은 발생 시각 − 이 값 (발생 시각 기준, v2와 같은 의미)
 * @param idleTimeout     watermark: 파티션에 새 레코드가 이만큼(벽시계) 없으면 버퍼를 비운다
 * @param partitionIdle   true면 파티션마다 유휴를 판정한다. false면 컨슈머 스레드 전체가 유휴일 때만 (이전 동작)
 * @param gapTimeout      sequence: 앞 번호를 이만큼(벽시계) 기다려도 오지 않으면 건너뛴다
 * @param maxBuffer       파티션 하나의 버퍼가 이 크기를 넘으면 경고한다 (백프레셔는 하지 않는다)
 * @param stallThreshold  sequence·hybrid: 파티션을 이만큼(벽시계) 다루지 않았으면 컨슈머 정지로 보고 gap-timeout에서 뺀다.
 *  *                     정상 호출 간격(idle-timeout + poll-timeout)보다 커야 한다
 */
@ConfigurationProperties(prefix = "v3.ordering")
public record OrderingProperties(String mode, Duration allowedLateness, Duration idleTimeout, boolean partitionIdle, Duration gapTimeout, int maxBuffer, Duration stallThreshold) {
}
