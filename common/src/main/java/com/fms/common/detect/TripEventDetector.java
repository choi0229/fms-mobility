package com.fms.common.detect;

import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.telemetry.VehicleState;
import com.fms.common.trip.TripEvent;
import com.fms.common.trip.TripStateMachine;

import java.time.Instant;
import java.util.*;

/**
 * 묶음 하나를 시간순 타임라인으로 펼쳐 이벤트를 탐지한다. v1~v3가 모두 이 클래스를 쓴다.
 *
 * 처리 순서
 *   1. 상태(states)와 위치(points)를 recordedAt 순으로 합친다. 같은 시각이면 상태를 먼저 처리한다.
 *   2. 상태 → IgnitionDetector, 위치 → GeofenceDetector 로 판단한다.
 *   3. 이벤트가 나오면 TripStateMachine.apply 로 상태를 갱신한 뒤 다음 점을 판단한다.
 *   4. 묶음을 다 처리하면 lastChunkSeq 와 lastRecordedAt(본 데이터 중 가장 늦은 시각)을 갱신한다.
 *
 * 이 클래스는 묶음 사이의 순서를 검사하지 않는다. 늦게 도착한 옛 묶음도 그대로 처리한다.
 * 묶음 순서를 지키는 것은 파이프라인(v2 배치, v3 재정렬)의 책임이고, v1은 이 때문에 정합성이 깨진다.
 */
public class TripEventDetector implements EventDetector{

    private final IgnitionDetector ignitionDetector;
    private final GeofenceDetector geofenceDetector;

    public TripEventDetector(IgnitionDetector ignitionDetector, GeofenceDetector geofenceDetector) {
        this.ignitionDetector = ignitionDetector;
        this.geofenceDetector = geofenceDetector;
    }

    @Override
    public DetectionResult detect(VehicleSnapshot previous, TelemetryChunk chunk) {
        if(!Objects.equals(previous.vehicleId(), chunk.vehicleId())){
            throw new IllegalArgumentException("차량이 다르다: snapshot=" + previous.vehicleId() + ", chunk=" + chunk.vehicleId());
        }

        VehicleSnapshot current = previous;
        List<TripEvent> events = new ArrayList<>();

        for (Sample sample : timelineOf(chunk)) {
            List<TripEvent> found = switch (sample) {
                case StateSample s -> ignitionDetector.onState(current, s.state()).stream().toList();
                case PointSample p -> geofenceDetector.onPoint(current, p.point());
            };
            for (TripEvent event : found) {
                current = TripStateMachine.apply(current, event);
                events.add(event);
            }
        }

        VehicleSnapshot next = new VehicleSnapshot(
                current.vehicleId(),
                current.ignitionOn(),
                current.insideGeofenceIds(),
                current.lastEventType(),
                chunk.chunkSeq(),
                latestRecordedAt(previous, chunk)
        );
        return new DetectionResult(List.copyOf(events), next);
    }

    private List<Sample> timelineOf(TelemetryChunk chunk) {
        List<Sample> timeline = new ArrayList<>();
        chunk.states().forEach(state -> timeline.add(new StateSample(state)));
        chunk.points().forEach(point -> timeline.add(new PointSample(point)));
        timeline.sort(Comparator.comparing(Sample::recordedAt).thenComparing(Sample::priority));
        return timeline;
    }

    // 직전 상태와 이번 묶음을 통틀어 가장 늦은 데이터 시각. 예 묶음이 와도  뒤로 가지 않는다.
    private Instant latestRecordedAt(VehicleSnapshot previous, TelemetryChunk chunk) {
        Instant latest = previous.lastRecordedAt();
        for (VehicleState state : chunk.states()) {
            latest = later(latest, state.recordedAt());
        }
        for (GpsPoint point : chunk.points()) {
            latest = later(latest, point.recordedAt());
        }
        return latest;
    }

    private Instant later(Instant a, Instant b) {
        if (a == null) {
            return b;
        }
        return b.isAfter(a) ? b : a;
    }

    // 타임라인의 한 점. 같은 시각이면 priority가 작은 쪽(상태)을 먼저 처리한다.
    private sealed interface Sample permits StateSample, PointSample {
        Instant recordedAt();

        int priority();
    }

    private record StateSample(VehicleState state) implements Sample {
        public Instant recordedAt() {
            return state.recordedAt();
        }

        public int priority() {
            return 0;
        }
    }

    private record PointSample(GpsPoint point) implements Sample {
        public Instant recordedAt() {
            return point.recordedAt();
        }

        public int priority() {
            return 1;
        }
    }
}
