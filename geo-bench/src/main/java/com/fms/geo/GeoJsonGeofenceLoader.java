package com.fms.geo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.Geofence;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * GeoJSON FeatureCollection(bench/geo/load.sh가 만든 data/geo/seoul-parking.geojson)을 {@link Geofence} 목록으로 읽는다.
 *
 * - id: properties.id. 정수면 그 10진 표기 문자열(예: 31 → "31"), 문자열이면 그대로. 정답 CSV의 id와 같은 문자열이 된다
 * - name: properties.name (없거나 null이면 null)
 * - geometry: Polygon 또는 MultiPolygon. 좌표는 [경도, 위도] (CRS84). JTS x = 경도, y = 위도, PrecisionModel FLOATING, SRID 4326
 * - 좌표 숫자는 Jackson이 double로 읽는다(Double.parseDouble과 같은 반올림). 파일이 왕복 가능한 자리수(15)로 쓰였으면
 *   PostGIS의 double과 비트 단위로 같다(bench/results/geo-queries.md 1))
 */
public class GeoJsonGeofenceLoader {

    private static final Set<String> LON_LAT_CRS = Set.of(
            "urn:ogc:def:crs:OGC:1.3:CRS84", "urn:ogc:def:crs:OGC::CRS84", "EPSG:4326", "urn:ogc:def:crs:EPSG::4326");

    private final ObjectMapper mapper = new ObjectMapper();
    private final GeometryFactory factory = new GeometryFactory(new PrecisionModel(PrecisionModel.FLOATING), BruteForceGeofenceIndex.WGS84);

    public List<Geofence> load(Path path) throws IOException {
        try (InputStream in = Files.newInputStream(path)) {
            return read(in);
        }
    }

    public List<Geofence> read(InputStream in) throws IOException {
        return read(mapper.readTree(in));
    }

    List<Geofence> read(JsonNode root) {
        require("FeatureCollection".equals(root.path("type").asText()), "FeatureCollection이 아니다: " + root.path("type"));
        checkCrs(root.path("crs"));

        List<Geofence> geofences = new ArrayList<>();
        for (JsonNode feature : root.path("features")) {
            JsonNode properties = feature.path("properties");
            String id = idOf(properties.path("id"));
            JsonNode name = properties.path("name");
            geofences.add(new Geofence(id, name.isTextual() ? name.asText() : null, geometryOf(id, feature.path("geometry"))));
        }
        return List.copyOf(geofences);
    }

    // CRS84와 EPSG:4326만 받는다. 다른 좌표계면 경도·위도로 읽은 값이 엉뚱한 곳이 된다 (crs가 없으면 RFC 7946 기본값 CRS84)
    private void checkCrs(JsonNode crs) {
        if (crs.isMissingNode() || crs.isNull()) {
            return;
        }
        String name = crs.path("properties").path("name").asText();
        require(LON_LAT_CRS.contains(name), "지원하지 않는 crs: " + name);
    }

    // 정수 id는 10진 표기로. 1.0 같은 실수 id는 "1.0"이 되어 정답 CSV의 "1"과 어긋나므로 거부한다
    private String idOf(JsonNode id) {
        if (id.isIntegralNumber()) {
            return id.bigIntegerValue().toString();
        }
        require(id.isTextual() && !id.asText().isEmpty(), "properties.id는 정수나 문자열이어야 한다: " + id);
        return id.asText();
    }

    private Geometry geometryOf(String id, JsonNode geometry) {
        String type = geometry.path("type").asText();
        JsonNode coordinates = geometry.path("coordinates");
        return switch (type) {
            case "Polygon" -> polygonOf(id, coordinates);
            case "MultiPolygon" -> {
                Polygon[] parts = new Polygon[coordinates.size()];
                for (int i = 0; i < parts.length; i++) {
                    parts[i] = polygonOf(id, coordinates.get(i));
                }
                yield factory.createMultiPolygon(parts);
            }
            default -> throw new IllegalArgumentException("id " + id + ": Polygon·MultiPolygon이 아니다: " + type);
        };
    }

    // 첫 고리가 바깥, 나머지가 구멍. 닫히지 않은 고리는 createLinearRing이 거부한다
    private Polygon polygonOf(String id, JsonNode rings) {
        require(rings.isArray() && !rings.isEmpty(), "id " + id + ": 고리가 없다");
        LinearRing shell = ringOf(id, rings.get(0));
        LinearRing[] holes = new LinearRing[rings.size() - 1];
        for (int i = 1; i < rings.size(); i++) {
            holes[i - 1] = ringOf(id, rings.get(i));
        }
        return factory.createPolygon(shell, holes);
    }

    private LinearRing ringOf(String id, JsonNode positions) {
        Coordinate[] coordinates = new Coordinate[positions.size()];
        for (int i = 0; i < coordinates.length; i++) {
            JsonNode position = positions.get(i);
            require(position.size() == 2 && position.get(0).isNumber() && position.get(1).isNumber(),
                    "id " + id + ": 좌표는 [경도, 위도] 숫자 두 개여야 한다: " + position);
            coordinates[i] = new Coordinate(position.get(0).doubleValue(), position.get(1).doubleValue());
        }
        try {
            return factory.createLinearRing(coordinates);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("id " + id + ": " + e.getMessage(), e);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
