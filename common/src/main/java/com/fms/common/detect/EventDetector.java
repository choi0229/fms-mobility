package com.fms.common.detect;

import com.fms.common.telemetry.TelemetryChunk;

/**
 * 직전 상태 + 새 묶음 → 이벤트 + 다음 상태.
 * 순수 함수로 유지한다(저장·발행·락은 버전별 앱이 담당). 그래야 v1~v3가 같은 탐지 로직을 공유한다.
 */
public interface EventDetector {

    DetectionResult detect(VehicleSnapshot previous, TelemetryChunk chunk);
}
