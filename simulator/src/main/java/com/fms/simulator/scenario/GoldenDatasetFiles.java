package com.fms.simulator.scenario;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fms.common.telemetry.TelemetryChunk;
import com.fms.common.trip.TripEvent;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 골든 데이터셋을 폴더 하나에 저장하고 읽는다.
 *
 *   manifest.json      : 생성 조건
 *   telemetry.jsonl    : TelemetryChunk 한 줄씩, sentAt 순
 *   ground-truth.jsonl : TripEvent 한 줄씩, vehicleId → occurredAt 순 (SequenceVerifier의 전제)
 */
public class GoldenDatasetFiles {

    static final String MANIFEST = "manifest.json";
    static final String TELEMETRY = "telemetry.jsonl";
    static final String GROUND_TRUTH = "ground-truth.jsonl";

    private static final Comparator<TelemetryChunk> BY_SENT_AT = Comparator.comparing(TelemetryChunk::sentAt);
    private static final Comparator<TripEvent> BY_VEHICLE_THEN_TIME = Comparator.comparing(TripEvent::vehicleId).thenComparing(TripEvent::occurredAt);

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(SerializationFeature.INDENT_OUTPUT)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .setSerializationInclusion(JsonInclude.Include.NON_NULL);

    public void write(Path dir, GoldenDataset dataset) {
        try{
            Files.createDirectories(dir);
            objectMapper.writerWithDefaultPrettyPrinter()
                    .writeValue(dir.resolve(MANIFEST).toFile(), dataset.manifest());
            writeLines(dir.resolve(TELEMETRY), dataset.chunks().stream().sorted(BY_SENT_AT).toList());
            writeLines(dir.resolve(GROUND_TRUTH), dataset.groundTruth().stream().sorted(BY_VEHICLE_THEN_TIME).toList());
        } catch (IOException e) {
            throw new UncheckedIOException("골든 데이터셋 저장 실패 "+dir, e);
        }
    }

    public GoldenDataset read(Path dir) {
        try{
            GoldenManifest manifest = objectMapper.readValue(dir.resolve(MANIFEST).toFile(), GoldenManifest.class);
            if (manifest.formatVersion() != GoldenManifest.CURRENT_FORMAT_VERSION) {
                throw new IllegalStateException("지원하지 않는 형식 버전: "+ manifest.formatVersion() + " (현재 "+ GoldenManifest.CURRENT_FORMAT_VERSION + ")");
            }
            List<TelemetryChunk> chunks = readLines(dir.resolve(TELEMETRY), TelemetryChunk.class);
            List<TripEvent> groundTruth = readLines(dir.resolve(GROUND_TRUTH), TripEvent.class);
            return new GoldenDataset(manifest, chunks, groundTruth);
        } catch (IOException e) {
            throw new UncheckedIOException("골든 데이터셋 읽기 실패: "+ dir, e);
        }
    }

    private <T> void writeLines(Path file, List<T> items) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(file)){
            for(T item : items) {
                writer.write(objectMapper.writeValueAsString(item));
                writer.newLine();
            }
        }
    }

    private <T> List<T> readLines(Path file, Class<T> type) throws IOException {
        List<T> items = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(file)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if(!line.isBlank()) {
                    items.add(objectMapper.readValue(line, type));
                }
            }
        }
        return items;
    }
}
