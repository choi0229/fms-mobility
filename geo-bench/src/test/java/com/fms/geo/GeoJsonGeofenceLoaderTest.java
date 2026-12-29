package com.fms.geo;

import com.fms.common.geo.Geofence;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeoJsonGeofenceLoaderTest {

    private final GeoJsonGeofenceLoader loader = new GeoJsonGeofenceLoader();

    private List<Geofence> read(String json) throws IOException {
        return loader.read(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
    }

    private static String collection(String crs, String... features) {
        return "{\"type\":\"FeatureCollection\"" + (crs == null ? "" : ",\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"" + crs + "\"}}")
                + ",\"features\":[" + String.join(",", features) + "]}";
    }

    private static String feature(String id, String name, String geometry) {
        return "{\"type\":\"Feature\",\"properties\":{\"id\":" + id + ",\"name\":" + name + "},\"geometry\":" + geometry + "}";
    }

    private static final String SQUARE = "[[127.0,37.5],[127.001,37.5],[127.001,37.501],[127.0,37.501],[127.0,37.5]]";
    private static final String HOLE = "[[127.0002,37.5002],[127.0002,37.5004],[127.0004,37.5004],[127.0004,37.5002],[127.0002,37.5002]]";

    @Test
    void Polygon과_MultiPolygon과_구멍을_읽는다() throws IOException {
        List<Geofence> g = read(collection("urn:ogc:def:crs:OGC:1.3:CRS84",
                feature("31", "\"공영주차장\"", "{\"type\":\"Polygon\",\"coordinates\":[" + SQUARE + "," + HOLE + "]}"),
                feature("47280", "null", "{\"type\":\"MultiPolygon\",\"coordinates\":[[" + SQUARE + "],[" + SQUARE.replace("127.0", "127.1") + "]]}")));

        assertThat(g).extracting(Geofence::id).containsExactly("31", "47280");
        assertThat(g.get(0).name()).isEqualTo("공영주차장");
        assertThat(g.get(1).name()).isNull();
        assertThat(g.get(0).geometry()).isInstanceOf(Polygon.class);
        assertThat(((Polygon) g.get(0).geometry()).getNumInteriorRing()).isEqualTo(1);
        assertThat(g.get(1).geometry()).isInstanceOf(MultiPolygon.class);
        assertThat(g.get(1).geometry().getNumGeometries()).isEqualTo(2);
        assertThat(g.get(0).geometry().getSRID()).isEqualTo(4326);
    }

    @Test
    void 좌표는_경도_위도_순서이고_double_그대로다() throws IOException {
        // MakeValid가 만든 13~14자리 꼭짓점(geo-queries.md 1)). 문자열 → double이 PostGIS 값과 같아야 한다
        String ring = "[[126.9767890835678,37.50371425199784],[126.977,37.5037],[126.977,37.504],[126.9767890835678,37.50371425199784]]";
        Geofence g = read(collection(null, feature("1", "null", "{\"type\":\"Polygon\",\"coordinates\":[" + ring + "]}"))).get(0);

        Coordinate first = g.geometry().getCoordinates()[0];
        assertThat(first.x).isEqualTo(126.9767890835678);
        assertThat(first.y).isEqualTo(37.50371425199784);
    }

    @Test
    void 정수_id는_10진_문자열_문자열_id는_그대로() throws IOException {
        String poly = "{\"type\":\"Polygon\",\"coordinates\":[" + SQUARE + "]}";
        List<Geofence> g = read(collection(null, feature("9", "null", poly), feature("\"p-1\"", "null", poly)));

        assertThat(g).extracting(Geofence::id).containsExactly("9", "p-1");
    }

    @Test
    void 실수_id는_거부한다() {
        String poly = "{\"type\":\"Polygon\",\"coordinates\":[" + SQUARE + "]}";
        assertThatThrownBy(() -> read(collection(null, feature("1.0", "null", poly))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("properties.id");
    }

    @Test
    void 경위도가_아닌_crs는_거부한다() {
        String poly = "{\"type\":\"Polygon\",\"coordinates\":[" + SQUARE + "]}";
        assertThatThrownBy(() -> read(collection("urn:ogc:def:crs:EPSG::5179", feature("1", "null", poly))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("crs");
    }

    @Test
    void 닫히지_않은_고리는_거부한다() {
        String open = "{\"type\":\"Polygon\",\"coordinates\":[[[127.0,37.5],[127.001,37.5],[127.001,37.501],[127.0,37.501]]]}";
        assertThatThrownBy(() -> read(collection(null, feature("7", "null", open))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("id 7");
    }

    @Test
    void 면이_아닌_도형은_거부한다() {
        assertThatThrownBy(() -> read(collection(null, feature("1", "null", "{\"type\":\"Point\",\"coordinates\":[127.0,37.5]}"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Point");
    }

    @Test
    void 실제_파일_seoul_parking_geojson() throws IOException {
        var dir = GeoTestData.require(getClass(), GeoTestData.PARKING);
        List<Geofence> g = loader.load(dir.resolve(GeoTestData.PARKING));

        assertThat(g).hasSize(4554);
        assertThat(g).extracting(Geofence::id).doesNotHaveDuplicates().allMatch(id -> id.matches("[1-9][0-9]*"));
        assertThat(g.stream().filter(f -> f.geometry().getNumGeometries() > 1).count()).as("조각 2개 이상").isEqualTo(9);
        assertThat(g.stream().filter(f -> f.geometry() instanceof Polygon p && p.getNumInteriorRing() > 0
                || f.geometry() instanceof MultiPolygon m && hasHole(m)).count()).as("구멍 있음").isEqualTo(7);
        assertThat(g.stream().mapToInt(f -> f.geometry().getNumPoints()).sum()).as("꼭짓점 합 (geo-data.md 3절)").isEqualTo(32531);
        // id 47280 (relation 19002981): 정밀도 7로 쓰면 반올림되던 꼭짓점
        Geofence dongjak = g.stream().filter(f -> f.id().equals("47280")).findFirst().orElseThrow();
        assertThat(Arrays.asList(dongjak.geometry().getCoordinates()))
                .contains(new Coordinate(126.9767890835678, 37.50371425199784));
    }

    private static boolean hasHole(MultiPolygon m) {
        for (int i = 0; i < m.getNumGeometries(); i++) {
            if (((Polygon) m.getGeometryN(i)).getNumInteriorRing() > 0) {
                return true;
            }
        }
        return false;
    }
}
