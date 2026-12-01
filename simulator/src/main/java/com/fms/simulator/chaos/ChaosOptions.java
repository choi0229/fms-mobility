package com.fms.simulator.chaos;

/**
 * 재생 단계에서만 적용하는 장애 주입 옵션. 생성 단계에 섞으면 정답이 오염된다.
 *
 * @param varyChunkSize    프로토콜·차량마다 묶음 크기를 다르게 해 도착 주기를 흔든다
 * @param maxDelayMillis   묶음 전송 지연의 최댓값(0이면 끔)
 * @param reorderRate      인접 묶음 순서를 뒤바꿔 보낼 확률(0.0 ~ 1.0)
 * @param gpsJitterMeters  좌표에 더할 랜덤 오차(0이면 끔)
 */
public record ChaosOptions(
        boolean varyChunkSize,
        long maxDelayMillis,
        double reorderRate,
        double gpsJitterMeters
) {
    public static ChaosOptions off() {
        return new ChaosOptions(false, 0, 0.0, 0.0);
    }
}
