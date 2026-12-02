package com.fms.simulator.scenario;

import java.time.Instant;

/**
 * @param chunkSeconds 단말기가 한 번에 보내는 데이터 구간 길이(초)
 * @param startTime    첫 차량이 출발하는 기준 시각 (차량마다 0~60초 늦게 출발)
 */
public record ScenarioConfig(
        int vehicleCount,
        long seed,
        int chunkSeconds,
        Instant startTime
) {
    public static final Instant DEFAULT_START = Instant.parse("2026-12-01T00:00:00Z");

    public static ScenarioConfig of(int vehicleCount, long seed) {
        return new ScenarioConfig(vehicleCount, seed, 10, DEFAULT_START);
    }
}
