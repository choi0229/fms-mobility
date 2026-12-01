package com.fms.common.verify;

/**
 * @param missing    정답에는 있는데 탐지 결과에 없는 이벤트 수
 * @param duplicated 같은 이벤트가 두 번 이상 탐지된 횟수(초과분)
 * @param outOfOrder 차량별로 정답과 다른 순서로 나온 이벤트 수
 * @param unexpected 정답에 없는 이벤트(오탐) 수
 */
public record VerificationResult(
        int expectedCount,
        int actualCount,
        int missing,
        int duplicated,
        int outOfOrder,
        int unexpected
) {
    /** TODO(직접 정의): 오류율의 분모를 무엇으로 할지 정하고 README에 근거를 남기자. */
    public double errorRate() {
        throw new UnsupportedOperationException("TODO: 오류율 정의");
    }

    public boolean isPerfect() {
        return missing == 0 && duplicated == 0 && outOfOrder == 0 && unexpected == 0;
    }
}
