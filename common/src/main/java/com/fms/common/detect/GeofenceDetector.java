package com.fms.common.detect;

import com.fms.common.geo.GeofenceIndex;
import com.fms.common.telemetry.TelemetryChunk;

/**
 * 직전에 안에 있던 지오펜스 집합과 현재 점이 포함된 집합을 비교해 ENTER / EXIT를 만든다.
 *
 * TODO(직접 구현):
 *  - 1차: 점마다 index.containing() 결과와 previous.insideGeofenceIds()의 차집합
 *  - 2차(실험 후): GPS 튐 대응으로 히스테리시스·체류 시간 조건 추가
 */
public class GeofenceDetector implements EventDetector {

    private final GeofenceIndex index;

    public GeofenceDetector(GeofenceIndex index) {
        this.index = index;
    }

    @Override
    public DetectionResult detect(VehicleSnapshot previous, TelemetryChunk chunk) {
        throw new UnsupportedOperationException("TODO: 지오펜스 진입·이탈 탐지");
    }
}
