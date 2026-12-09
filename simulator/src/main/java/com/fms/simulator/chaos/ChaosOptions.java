package com.fms.simulator.chaos;

/**
 * 재생 단계에서만 적용하는 도착 지연. 생성 단계에 섞지 않는다(정답 오염 방지).
 *
 * 모든 묶음은 sentAt + [0, baseJitterMillis] 사이에 도착한다.
 * 그중 delayedRatio 비율의 묶음은 [minExtraDelayMillis, maxExtraDelayMillis]만큼 더 늦게 도착한다.
 * → 늦은 묶음보다 다음 묶음이 먼저 도착하면 차량별 순서가 뒤집힌다.
 *
 * @param seed 시나리오 seed와 별도. 같은 데이터에 다른 역순 패턴을 줄 수 있다.
 */
public record ChaosOptions(
        long seed,
        long baseJitterMillis,
        double delayedRatio,
        long minExtraDelayMillis,
        long maxExtraDelayMillis,
        double dropRatio
) {
    public ChaosOptions {
        if(baseJitterMillis < 0 || minExtraDelayMillis < 0 || maxExtraDelayMillis < minExtraDelayMillis) {
            throw new IllegalArgumentException("지연 범위가 잘못됐다");
        }
        if(delayedRatio < 0 || delayedRatio > 1) {
            throw new IllegalArgumentException("delayedRatio는 0~1: " + delayedRatio);
        }
        if(dropRatio < 0 || dropRatio > 1) {
            throw new IllegalArgumentException("dropRatio는 0~1: " + dropRatio);
        }
    }

    // 지연 없음: 모든 묶음이 sentAt에 도착
    public static ChaosOptions off() {
        return new ChaosOptions(0, 0, 0.0, 0, 0, 0.0);
    }

    // 시작용 기본값: 0~200ms 흔들림, 10%는 5~30초 추가 지연
    public static ChaosOptions reordered(long seed) {
        return new ChaosOptions(seed, 200, 0.1, 5_000, 30_000, 0.0);
    }

    public ChaosOptions withDropRatio(double dropRatio) {
        return new ChaosOptions(seed, baseJitterMillis, delayedRatio, minExtraDelayMillis, maxExtraDelayMillis, dropRatio);
    }
}
