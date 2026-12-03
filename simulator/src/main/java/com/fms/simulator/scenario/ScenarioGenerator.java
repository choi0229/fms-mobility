package com.fms.simulator.scenario;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.geo.ParkingLot;
import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.trip.TripEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * 최소판 시나리오 생성기 (OSRM 없이 직선 경로).
 *
 * 차량마다
 *   트립 1: 주차장 밖 1~2km에서 시동 ON → 주차장까지 주행 → 30초 정차 → 시동 OFF
 *   주차  : 5분
 *   트립 2: 주차장 안에서 시동 ON → 주차장 밖 1~2km로 주행 → 시동 OFF
 *
 * 같은 seed면 항상 같은 결과가 나온다. 무작위 값은 모두 하나의 Random(seed)에서 꺼낸다.
 */
public class ScenarioGenerator {

    private static final int MAX_START_OFFSET_SECONDS = 60;
    private static final double MIN_DISTANCE_METERS = 1_000;
    private static final double MAX_DISTANCE_METERS = 2_000;
    private static final double MIN_SPEED_KMH = 30;
    private static final double MAX_SPEED_KMH = 50;
    private static final int IDLE_IN_PARKING_SECONDS = 30;
    private static final int PARKED_SECONDS = 300;

    private final List<ParkingLot> parkingLots;
    private final GeofenceIndex index;

    public ScenarioGenerator() {
        this(ParkingLot.defaults());
    }

    public ScenarioGenerator(List<ParkingLot> parkingLots) {
        this.parkingLots = parkingLots;
        this.index = new BruteForceGeofenceIndex(parkingLots.stream().map(ParkingLot::toGeofence).toList());
    }

    public GoldenDataset generate(ScenarioConfig config) {
        Random random = new Random(config.seed());
        List<TelemetryChunk> chunks = new ArrayList<>();
        List<TripEvent> groundTruth = new ArrayList<>();

        for (int i = 0; i < config.vehicleCount(); i++) {
            String vehicleId = String.format("car-%03d", i);
            ParkingLot lot = parkingLots.get(random.nextInt(parkingLots.size()));
            Protocol protocol = random.nextBoolean() ? Protocol.PROTOCOL_A : Protocol.PROTOCOL_B;
            double speed = between(random, MIN_SPEED_KMH, MAX_SPEED_KMH);
            double[] origin = pointArround(lot, random);
            double[] destination = pointArround(lot, random);

            VehicleTrack track = new VehicleTrack(vehicleId, index, config.startTime().plusSeconds(random.nextInt(MAX_START_OFFSET_SECONDS)), origin[0], origin[1]);
            track.ignitionOn();
            track.driveTo(lot.lat(), lot.lon(), speed);
            track.idle(IDLE_IN_PARKING_SECONDS);
            track.ignitionOff();

            track.park(PARKED_SECONDS);

            track.ignitionOn();
            track.driveTo(destination[0], destination[1], speed);
            track.ignitionOff();

            chunks.addAll(track.toChunks(config.chunkSeconds(), protocol));
            groundTruth.addAll(track.groundTruth());
        }

        return new GoldenDataset(GoldenManifest.of(config.seed(), config.vehicleCount()), chunks, groundTruth);
    }

    // 주차장 중심에서 1~2km 떨어진 무작위 방향의 점 {위도, 경도}
    private double[] pointArround(ParkingLot lot, Random random) {
        double distance = between(random, MIN_DISTANCE_METERS, MAX_DISTANCE_METERS);
        double angle = random.nextDouble() * 2 * Math.PI;
        double lat = lot.lat() + com.fms.common.geo.GeoMath.metersToLat(distance * Math.sin(angle));
        double lon = lot.lon() + com.fms.common.geo.GeoMath.metersToLon(distance * Math.cos(angle), lot.lat());
        return new double[]{lat, lon};
    }

    private static double between(Random random, double min, double max) {
        return min + random.nextDouble() * (max - min);
    }
}
