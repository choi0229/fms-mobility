package com.fms.simulator.scenario;

import java.time.Instant;

/**
 * 골든 데이터셋의 생성 조건. 같은 seed와 차량 수면 같은 데이터가 나와야 한다.
 *
 * @param formatVersion 파일 형식이 바뀌면 올린다. 읽을 때 다르면 거부한다.
 */
public record GoldenManifest (
        int formatVersion,
        long seed,
        int vehicleCount,
        Instant generatedAt
) {
    public static final int CURRENT_FORMAT_VERSION = 1;

    public static GoldenManifest of(long seed, int vehicleCount) {
        return new GoldenManifest(CURRENT_FORMAT_VERSION, seed, vehicleCount, Instant.now());
    }
}
