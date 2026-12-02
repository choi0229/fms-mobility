package com.fms.simulator.scenario;

import com.fms.common.telemetry.GpsPoint;
import com.fms.common.telemetry.Protocol;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.telemetry.VehicleState;
import com.fms.common.trip.TripEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static com.fms.common.trip.TripEventType.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GoldenDatasetFilesTest {

    private static final Instant T0 = Instant.parse("2026-12-01T09:00:00Z");

    private final GoldenDatasetFiles files = new GoldenDatasetFiles();

    private final TelemetryChunk chunk = new TelemetryChunk(
            "car-1", 0, Protocol.PROTOCOL_A,
            List.of(new GpsPoint(37.5, 127.0, 30.0, T0)),
            List.of(new VehicleState(true, 80.0, T0)),
            T0.plusSeconds(1)
    );

    private final TripEvent start = TripEvent.of("car-1", TRIP_START, T0);
    private final TripEvent enter = new TripEvent("car-1", GEOFENCE_ENTER, T0.plusSeconds(600), "parking-1");

    @Test
    void 저장한_데이터셋을_그대로_다시_읽는다(@TempDir Path dir) {
        GoldenDataset dataset = new GoldenDataset(GoldenManifest.of(42, 1), List.of(chunk), List.of(start, enter));

        files.write(dir, dataset);
        GoldenDataset read = files.read(dir);

        assertThat(read.manifest()).isEqualTo(dataset.manifest());
        assertThat(read.chunks()).containsExactly(chunk);
        assertThat(read.groundTruth()).containsExactly(start, enter);
    }

    @Test
    void 정답은_차량_발생시각_순으로_저장된다(@TempDir Path dir) {
        TripEvent otherCar = TripEvent.of("car-0", TRIP_START, T0.plusSeconds(5));
        GoldenDataset dataset = new GoldenDataset(GoldenManifest.of(42, 2), List.of(), List.of(enter, start, otherCar));

        files.write(dir, dataset);

        assertThat(files.read(dir).groundTruth()).containsExactly(otherCar, start, enter);
    }

    @Test
    void 한_줄에_하나씩_저장하고_null_필드는_생략한다(@TempDir Path dir) throws Exception {
        files.write(dir, new GoldenDataset(GoldenManifest.of(42, 1), List.of(), List.of(start, enter)));

        List<String> lines = Files.readAllLines(dir.resolve(GoldenDatasetFiles.GROUND_TRUTH));

        assertThat(lines).hasSize(2);
        assertThat(lines.get(0)).doesNotContain("geofenceId");
        assertThat(lines.get(0)).contains("\"occurredAt\":\"2026-12-01T09:00:00Z\"");
        assertThat(lines.get(1)).contains("\"geofenceId\":\"parking-1\"");
    }

    @Test
    void 형식_버전이_다르면_읽지_않는다(@TempDir Path dir) throws Exception {
        files.write(dir, new GoldenDataset(GoldenManifest.of(42, 1), List.of(), List.of()));
        Path manifest = dir.resolve(GoldenDatasetFiles.MANIFEST);
        Files.writeString(manifest, Files.readString(manifest).replace("\"formatVersion\" : 1", "\"formatVersion\" : 99"));

        assertThatThrownBy(() -> files.read(dir))
                .isInstanceOf(IllegalStateException.class);
    }
}