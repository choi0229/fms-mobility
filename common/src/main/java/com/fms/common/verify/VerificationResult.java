package com.fms.common.verify;

/**
 * @param missing    정답에는 있는데 탐지 결과에 없는 이벤트 수
 * @param duplicated 정답 이벤트가 정답보다 많이 나온 횟수(초과분)
 * @param outOfOrder 순서를 맞추려면 옮겨야하는 최소 이벤트 수(중복, 오탐 제외)
 * @param unexpected 정답에 없는 이벤트(오탐) 수
 * @param expectedTrips 정답 트립 수 (TRIP_START ~ TRIP_END)
 * @param perfectTrips 이벤트가 빠짐없이 순서대로 일치한 트립 수
 */
public record VerificationResult(
        int expectedCount,
        int actualCount,
        int missing,
        int duplicated,
        int outOfOrder,
        int unexpected,
        int expectedTrips,
        int perfectTrips
) {
    public int totalErrors() {
        return missing + duplicated + outOfOrder + unexpected;
    }

    // 오류 합계 / 정답 이벤트 수. 오탑이 많으면 1을 넘길 수 있다.
    public double errorRate() {
        if (expectedCount == 0) {
            return actualCount == 0 ? 0.0 : 1.0;
        }
        return (double) totalErrors() / expectedCount;
    }

    public boolean isPerfect() {
        return totalErrors() == 0;
    }

    // 정답과 일치한 이벤트 수(중복은 한번만 인정)
    public int truePositives() {
        return expectedCount - missing;
    }

    public double missingRate() {
        return ratio(missing, expectedCount, 0.0);
    }

    public double duplicateRate() {
        return ratio(duplicated, actualCount, 0.0);
    }

    public double outOfOrderRate() {
        return ratio(outOfOrder, expectedCount, 0.0);
    }

    // 탐지한 것 중 맞은 비율. 중복, 오탐이 늘면 떨어진다.
    public double precision() {
        return ratio(truePositives(), actualCount, expectedCount == 0 ? 1.0 : 0.0);
    }

    // 정답 중 찾아낸 비율. 누락이 늘면 떨어진다.
    public double recall() {
        return ratio(truePositives(), expectedCount, 1.0);
    }

    public double tripExactMatchRate() {
        return ratio(perfectTrips, expectedTrips, 1.0);
    }

    public VerificationResult plus(VerificationResult other) {
        return new VerificationResult(
                expectedCount + other.expectedCount,
                actualCount + other.actualCount,
                missing + other.missing,
                duplicated + other.duplicated,
                outOfOrder + other.outOfOrder,
                unexpected + other.unexpected,
                expectedTrips + other.expectedTrips,
                perfectTrips + other.perfectTrips
        );
    }

    public static VerificationResult empty() {
        return new VerificationResult(0, 0, 0, 0, 0, 0, 0, 0);
    }

    private static double ratio(int numerator, int denominator, double whenEmpty) {
        return denominator == 0 ? whenEmpty : (double) numerator / denominator;
    }
}
