package com.fms.geo.bench;

import com.fms.common.geo.Geofence;
import com.fms.geo.GeoJsonGeofenceLoader;
import com.fms.geo.GeoQueries;
import com.fms.geo.GeoQueries.QueryPoint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * 벤치마크 입력 (data/geo, git 제외). 위치는 시스템 속성 geo.data.dir (기본 data/geo).
 * - seoul: seoul-parking.geojson (4,554), korea: korea-parking.geojson (47,305, bench/geo/export_korea.sh)
 * - 질의 점: queries.csv. 전국 벤치마크도 같은 점(서울 안)을 쓴다
 */
public final class BenchData {

    private BenchData() {
    }

    public static Path dir() {
        return Path.of(System.getProperty("geo.data.dir", "data/geo"));
    }

    public static Path file(String name) {
        Path p = dir().resolve(name);
        if (!Files.exists(p)) {
            throw new IllegalStateException(p + " 없음 (git 제외 파일. bench/geo/load.sh, queries.sh, export_korea.sh로 만든다)");
        }
        return p;
    }

    public static List<Geofence> geofences(String dataset) {
        String name = switch (dataset) {
            case "seoul" -> "seoul-parking.geojson";
            case "korea" -> "korea-parking.geojson";
            default -> throw new IllegalArgumentException("dataset: " + dataset);
        };
        try {
            return new GeoJsonGeofenceLoader().load(file(name));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static List<QueryPoint> points() {
        try {
            return GeoQueries.readPoints(file("queries.csv"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static Map<String, List<String>> answers4326() {
        try {
            return GeoQueries.readAnswers(file("answers-4326.csv"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** kind의 점을 queries.csv 순서(id 순)대로. [0] = 위도, [1] = 경도 */
    public static double[][] pointsOf(String kind) {
        List<QueryPoint> ps = points().stream().filter(p -> p.kind().equals(kind)).toList();
        if (ps.isEmpty()) {
            throw new IllegalArgumentException("kind: " + kind);
        }
        double[] lat = new double[ps.size()];
        double[] lon = new double[ps.size()];
        for (int i = 0; i < ps.size(); i++) {
            lat[i] = ps.get(i).lat();
            lon[i] = ps.get(i).lon();
        }
        return new double[][]{lat, lon};
    }
}
