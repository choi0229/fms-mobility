package com.fms.simulator.scenario;

import com.fms.common.detect.DetectionResult;
import com.fms.common.detect.GeofenceDetector;
import com.fms.common.detect.IgnitionDetector;
import com.fms.common.detect.TripEventDetector;
import com.fms.common.detect.VehicleSnapshot;
import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.ParkingLot;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.trip.TripEvent;
import com.fms.common.verify.SequenceVerifier;
import com.fms.common.verify.VerificationResult;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;

class ScenarioGeneratorTest {

    private final List<ParkingLot> oneLot = List.of(ParkingLot.defaults().get(0));
    private final ScenarioGenerator generator = new ScenarioGenerator(oneLot);

    @Test
    void 같은_seed면_같은_데이터가_나온다() {
        GoldenDataset a = generator.generate(ScenarioConfig.of(10, 42));
        GoldenDataset b = generator.generate(ScenarioConfig.of(10, 42));

        assertThat(a.chunks()).isEqualTo(b.chunks());
        assertThat(a.groundTruth()).isEqualTo(b.groundTruth());
    }

    @Test
    void seed가_다르면_다른_데이터가_나온다() {
        assertThat(generator.generate(ScenarioConfig.of(10, 42)).chunks())
                .isNotEqualTo(generator.generate(ScenarioConfig.of(10, 7)).chunks());
    }

    @Test
    void 차량마다_진입_트립과_이탈_트립이_하나씩_있다() {
        GoldenDataset dataset = generator.generate(ScenarioConfig.of(10, 42));

        Map<String, List<TripEvent>> byVehicle = dataset.groundTruth().stream()
                .collect(Collectors.groupingBy(TripEvent::vehicleId));

        assertThat(byVehicle).hasSize(10);
        byVehicle.values().forEach(events -> assertThat(events).extracting(TripEvent::type)
                .containsExactly(TRIP_START, GEOFENCE_ENTER, TRIP_END, TRIP_START, GEOFENCE_EXIT, TRIP_END));
    }

    @Test
    void 모든_차량은_주차장_밖에서_출발한다() {
        GoldenDataset dataset = generator.generate(ScenarioConfig.of(10, 42));
        BruteForceGeofenceIndex index = indexOf(oneLot);

        dataset.chunks().stream()
                .filter(chunk -> chunk.chunkSeq() == 0)
                .map(chunk -> chunk.points().get(0))
                .forEach(first -> assertThat(index.containing(first.lat(), first.lon())).isEmpty());
    }

    @Test
    void 묶음_번호는_차량별로_0부터_연속이고_전송_시각은_데이터보다_늦다() {
        GoldenDataset dataset = generator.generate(ScenarioConfig.of(10, 42));

        chunksByVehicle(dataset).values().forEach(chunks -> {
            for (int i = 0; i < chunks.size(); i++) {
                TelemetryChunk chunk = chunks.get(i);
                assertThat(chunk.chunkSeq()).isEqualTo(i);
                chunk.points().forEach(p -> assertThat(p.recordedAt()).isBeforeOrEqualTo(chunk.sentAt()));
            }
        });
    }

    @Test
    void 정상_순서로_탐지하면_정답과_완전히_일치한다() {
        List<ParkingLot> lots = ParkingLot.defaults();
        GoldenDataset dataset = new ScenarioGenerator(lots).generate(ScenarioConfig.of(10, 42));
        TripEventDetector detector = new TripEventDetector(
                new IgnitionDetector(), new GeofenceDetector(indexOf(lots)));

        List<TripEvent> actual = new ArrayList<>();
        chunksByVehicle(dataset).forEach((vehicleId, chunks) -> {
            VehicleSnapshot snapshot = VehicleSnapshot.initial(vehicleId);
            for (TelemetryChunk chunk : chunks) {
                DetectionResult result = detector.detect(snapshot, chunk);
                snapshot = result.nextSnapshot();
                actual.addAll(result.events());
            }
        });

        VerificationResult result = new SequenceVerifier().verify(dataset.groundTruth(), actual);

        assertThat(result.isPerfect()).isTrue();
        assertThat(result.expectedTrips()).isEqualTo(20);
        assertThat(result.tripExactMatchRate()).isEqualTo(1.0);
    }

    private Map<String, List<TelemetryChunk>> chunksByVehicle(GoldenDataset dataset) {
        return dataset.chunks().stream()
                .sorted(Comparator.comparingLong(TelemetryChunk::chunkSeq))
                .collect(Collectors.groupingBy(TelemetryChunk::vehicleId));
    }

    private BruteForceGeofenceIndex indexOf(List<ParkingLot> lots) {
        return new BruteForceGeofenceIndex(lots.stream().map(ParkingLot::toGeofence).toList());
    }
}