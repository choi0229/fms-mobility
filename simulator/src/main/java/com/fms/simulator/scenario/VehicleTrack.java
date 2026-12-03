package com.fms.simulator.scenario;

import com.fms.common.geo.GeoMath;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.telemetry.VehicleState;
import com.fms.common.trip.TripEvent;
import com.fms.common.trip.TripEventType;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * 차량 한 대의 움직임을 1초 단위로 기록한다. 데이터를 남기면서 같은 순간의 정답 이벤트도 함께 기록한다.
 *
 *   ignitionOn()  : 상태 기록 + TRIP_START + 현재 위치 한 점
 *   driveTo()     : 목적지까지 직선 보간, 1초마다 위치 한 점
 *   idle()        : 제자리에서 1초마다 위치 한 점 (속도 0)
 *   ignitionOff() : 1초 뒤 상태 기록 + TRIP_END
 *   park()        : 시간만 흐름 (데이터 없음)
 *
 * 시동이 켜져 있는 동안 60초마다 상태 데이터를 남긴다.
 * 정답의 ENTER/EXIT 규칙은 GeofenceDetector와 같다: EXIT 먼저, 같은 종류는 ID 순.
 */
public class VehicleTrack {

    private static final int STATE_INTERVAL_SECONDS = 60;
    private static final double FUEL_PER_METER = 0.0005;

    private final String vehicleId;
    private final GeofenceIndex index;

    private Instant clock;
    private double lat;
    private double lon;
    private boolean ignitionOn;
    private double fuel = 80.0;
    private Instant lastStateAt;
    private Set<String> inside = new HashSet<>();

    private final List<GpsPoint> points = new ArrayList<>();
    private final List<VehicleState> states = new ArrayList<>();
    private final List<TripEvent> groundTruth = new ArrayList<>();

    VehicleTrack(String vehicleId, GeofenceIndex index, Instant start, double lat, double lon) {
        this.vehicleId = vehicleId;
        this.index = index;
        this.clock = start;
        this.lat = lat;
        this.lon = lon;
    }

    void ignitionOn() {
        ignitionOn = true;
        recordState();
        groundTruth.add(TripEvent.of(vehicleId, TripEventType.TRIP_START, clock));
        emitPoint(0);
    }

    void ignitionOff() {
        tick();
        ignitionOn = false;
        recordState();
        groundTruth.add(TripEvent.of(vehicleId, TripEventType.TRIP_END, clock));
    }

    void driveTo(double targetLat, double targetLon, double speedKmh) {
        double startLat = lat;
        double startLon = lon;
        double distance = GeoMath.distanceMeters(startLat, startLon, targetLat, targetLon);
        double metersPerSecond = speedKmh / 3.6;
        int steps = Math.max(1, (int) Math.ceil(distance / metersPerSecond));
        for (int step = 1; step <= steps; step++) {
            tick();
            double ratio = (double) step / steps;
            lat = startLat + (targetLat - startLat) * ratio;
            lon = startLon + (targetLon - startLon) * ratio;
            fuel -= (distance / steps) * FUEL_PER_METER;
            emitPoint(speedKmh);
        }
    }

    void idle(int seconds) {
        for (int i = 0; i < seconds; i++) {
            tick();
            emitPoint(0);
        }
    }

    void park(int seconds) {
        clock = clock.plusSeconds(seconds);
    }

    List<TripEvent> groundTruth() {
        return groundTruth;
    }

    // 첫 데이터 시각부터 chunkSeconds 구간으로 나눠 묶는다. 데이터가 없는 구간은 건너뛰고, 번호는 0부터 연속
    List<TelemetryChunk> toChunks(int chunkSeconds, Protocol protocol) {
        Instant origin = earliest();
        TreeMap<Long, List<GpsPoint>> pointWindows = new TreeMap<>();
        TreeMap<Long, List<VehicleState>> stateWindows = new TreeMap<>();
        for (GpsPoint p : points) {
            pointWindows.computeIfAbsent(window(origin, p.recordedAt(), chunkSeconds), k -> new ArrayList<>()).add(p);
        }
        for (VehicleState s : states) {
            stateWindows.computeIfAbsent(window(origin, s.recordedAt(), chunkSeconds), k -> new ArrayList<>()).add(s);
        }

        Set<Long> windows = new TreeSet<>(pointWindows.keySet());
        windows.addAll(stateWindows.keySet());

        List<TelemetryChunk> chunks = new ArrayList<>();
        long seq = 0;
        for (long w : windows) {
            Instant sentAt = origin.plusSeconds((w + 1) * chunkSeconds);
            chunks.add(new TelemetryChunk(
                    vehicleId,
                    seq++,
                    protocol,
                    List.copyOf(pointWindows.getOrDefault(w, List.of())),
                    List.copyOf(stateWindows.getOrDefault(w, List.of())),
                    sentAt
            ));
        }
        return chunks;
    }

    private void tick() {
        clock = clock.plusSeconds(1);
        if (ignitionOn && Duration.between(lastStateAt, clock).getSeconds() >= STATE_INTERVAL_SECONDS) {
            recordState();
        }
    }

    private void recordState() {
        states.add(new VehicleState(ignitionOn, fuel, clock));
        lastStateAt = clock;
    }

    private void emitPoint(double speedKmh) {
        points.add(new GpsPoint(lat, lon, speedKmh, clock));
        if (!ignitionOn) {
            return;
        }
        Set<String> now = index.containing(lat, lon);
        inside.stream().filter(id -> !now.contains(id)).sorted()
                .forEach(id -> groundTruth.add(new TripEvent(vehicleId, TripEventType.GEOFENCE_EXIT, clock, id)));
        now.stream().filter(id -> !inside.contains(id)).sorted()
                .forEach(id -> groundTruth.add(new TripEvent(vehicleId, TripEventType.GEOFENCE_ENTER, clock, id)));
        inside = new HashSet<>(now);
    }

    private Instant earliest() {
        Instant first = points.get(0).recordedAt();
        if (!states.isEmpty() && states.get(0).recordedAt().isBefore(first)) {
            first = states.get(0).recordedAt();
        }
        return first;
    }

    private static long window(Instant origin, Instant at, int chunkSeconds) {
        return Duration.between(origin, at).getSeconds() / chunkSeconds;
    }
}
