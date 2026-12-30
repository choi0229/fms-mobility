package com.fms.geo;

import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import com.fms.geo.GeoQueries.QueryPoint;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.util.AffineTransformation;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 실제 서울 주차장(data/geo/seoul-parking.geojson)과 질의 점 94,300개로 PostGIS 정답(answers-4326.csv, ST_Covers)과 대조한다.
 * 구현체마다 상속해서 {@link #create}만 채운다. data/geo가 없으면 이유를 찍고 건너뛴다.
 *
 * - uniform·inside·near·vertex·overlap: 점마다 결과 집합이 정답과 완전히 같아야 한다
 * - edge: 일치율만 기록한다. 다른 점은 두 결과의 차집합에 든 주차장 경계까지 거리가 1mm 이하여야 한다
 * - id는 로더가 정답 CSV와 같은 10진 문자열로 만든다. 집합으로 비교하고, String 순 정렬은 따로 확인한다
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class GeofenceAnswerTest {

    protected abstract GeofenceIndex create(List<Geofence> geofences);

    private static final double EARTH_RADIUS_M = 6_371_008.8;
    private static final double EDGE_TOLERANCE_M = 0.001;

    private Map<String, Geofence> geofences;
    private List<QueryPoint> points;
    private Map<String, List<String>> answers;
    private Map<String, List<String>> results;

    @BeforeAll
    void loadAndQueryAll() throws IOException {
        Path dir = GeoTestData.require(getClass(), GeoTestData.PARKING, GeoTestData.QUERIES, GeoTestData.ANSWERS_4326);
        List<Geofence> loaded = new GeoJsonGeofenceLoader().load(dir.resolve(GeoTestData.PARKING));
        geofences = loaded.stream().collect(Collectors.toMap(Geofence::id, Function.identity()));
        points = GeoQueries.readPoints(dir.resolve(GeoTestData.QUERIES));
        answers = GeoQueries.readAnswers(dir.resolve(GeoTestData.ANSWERS_4326));

        long t0 = System.nanoTime();
        GeofenceIndex index = create(loaded);
        long t1 = System.nanoTime();
        results = new HashMap<>();
        for (QueryPoint p : points) {
            results.put(p.id(), index.containing(p.lat(), p.lon()));
        }
        long t2 = System.nanoTime();
        System.out.printf("[geo-answers] %s: 주차장 %,d, 질의 점 %,d, 만들기 %.0fms, 질의 전체 %.0fms (참고용, 벤치마크 아님)%n",
                getClass().getSimpleName(), loaded.size(), points.size(), (t1 - t0) / 1e6, (t2 - t1) / 1e6);
    }

    @Test
    void 정답_CSV의_주차장_id는_모두_로더가_읽은_id와_같은_문자열이다() {
        Set<String> referenced = answers.values().stream().flatMap(List::stream).collect(Collectors.toSet());

        assertThat(geofences.keySet()).containsAll(referenced);
        assertThat(answers.keySet()).isEqualTo(points.stream().map(QueryPoint::id).collect(Collectors.toSet()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"uniform", "inside", "near", "vertex", "overlap"})
    void 정답과_집합이_완전히_같다(String kind) {
        List<String> mismatches = new ArrayList<>();
        int total = 0;
        for (QueryPoint p : pointsOf(kind)) {
            total++;
            Set<String> expected = new HashSet<>(answers.get(p.id()));
            Set<String> actual = new HashSet<>(results.get(p.id()));
            if (!expected.equals(actual)) {
                mismatches.add(p.id() + " (" + p.lon() + ", " + p.lat() + ") 정답 " + expected + " 결과 " + actual);
            }
        }
        System.out.printf("[geo-answers] %s %s: %,d / %,d 일치%n", getClass().getSimpleName(), kind, total - mismatches.size(), total);

        assertThat(total).as("%s 점 수", kind).isPositive();
        assertThat(mismatches).as("%s 정답과 다른 점 (앞 5개)", kind).isEmpty();
    }

    @Test
    void edge는_일치율을_기록하고_다른_점은_경계까지_1mm_이하다() {
        List<QueryPoint> edge = pointsOf("edge");
        int same = 0;
        double maxMeters = 0;
        List<String> far = new ArrayList<>();
        Map<String, Integer> direction = new LinkedHashMap<>(Map.of("정답에만", 0, "결과에만", 0));
        for (QueryPoint p : edge) {
            Set<String> expected = new HashSet<>(answers.get(p.id()));
            Set<String> actual = new HashSet<>(results.get(p.id()));
            if (expected.equals(actual)) {
                same++;
                continue;
            }
            Set<String> differing = new HashSet<>(expected);
            differing.addAll(actual);
            for (String id : differing) {
                if (expected.contains(id) && actual.contains(id)) {
                    continue;
                }
                direction.merge(expected.contains(id) ? "정답에만" : "결과에만", 1, Integer::sum);
                double meters = metersToBoundary(geofences.get(id).geometry(), p.lon(), p.lat());
                maxMeters = Math.max(maxMeters, meters);
                if (meters > EDGE_TOLERANCE_M) {
                    far.add(p.id() + " 주차장 " + id + " " + meters + "m");
                }
            }
        }
        System.out.printf("[geo-answers] %s edge: %,d / %,d 일치 (%.1f%%), 다른 주차장 %s, 경계까지 최대 %.3gm%n",
                getClass().getSimpleName(), same, edge.size(), 100.0 * same / edge.size(), direction, maxMeters);

        assertThat(edge).hasSize(2000);
        assertThat(far).as("경계에서 1mm 넘게 떨어졌는데 정답과 다른 점").isEmpty();
    }

    @Test
    void 결과는_id_String_순이고_중복이_없다() {
        List<String> unsorted = new ArrayList<>();
        for (QueryPoint p : points) {
            List<String> r = results.get(p.id());
            List<String> sorted = r.stream().distinct().sorted().toList();
            if (!r.equals(sorted)) {
                unsorted.add(p.id() + " " + r);
            }
        }
        assertThat(unsorted).as("String 순이 아니거나 중복인 결과").isEmpty();
    }

    private List<QueryPoint> pointsOf(String kind) {
        return points.stream().filter(p -> p.kind().equals(kind)).toList();
    }

    // 점을 원점으로 하는 국소 등거리 평면(경도 × cos(위도))으로 옮겨 경계까지 거리(m). mm 단위 비교에는 충분하다
    private static double metersToBoundary(Geometry geometry, double lon, double lat) {
        double metersPerDegree = Math.toRadians(1) * EARTH_RADIUS_M;
        AffineTransformation toLocal = new AffineTransformation()
                .translate(-lon, -lat)
                .scale(Math.cos(Math.toRadians(lat)) * metersPerDegree, metersPerDegree);
        Geometry boundary = toLocal.transform(geometry.getBoundary());
        GeometryFactory factory = boundary.getFactory();
        return boundary.distance(factory.createPoint(new Coordinate(0, 0)));
    }
}
