package com.fms.simulator.scenario;

/**
 * 최소판 시나리오(OSRM 없이):
 *   시동 ON → 직선 경로를 1초 간격으로 이동 → 하드코딩한 주차장 폴리곤 진입 → 정차 → 시동 OFF
 * 이동 데이터를 만들면서 같은 시점에 정답 이벤트(ground truth)도 함께 기록한다.
 *
 * TODO: 같은 seed면 항상 같은 결과가 나와야 한다(java.util.Random(seed) 하나만 사용).
 * TODO: 이후 OSRM 경로, OSM 주차장 폴리곤으로 교체.
 */
public class ScenarioGenerator {

    public GoldenDataset generate(int vehicleCount, long seed) {
        throw new UnsupportedOperationException("TODO: 최소판 시나리오 생성");
    }
}
