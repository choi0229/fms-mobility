package com.fms.common.geo;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.locationtech.jts.index.strtree.STRtree;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class StrTreeGeofenceIndex implements GeofenceIndex {

    // 트리에 넣는 물건 : 후보로 뽑혔을 때 id와 정밀 판정용 도형을 함께 돌려받는다
    private record Entry(String id, PreparedGeometry geometry){}

    // 좌표를 반올림하지 않는 FLOATING, 4326 (Brute Force와 같은 기준)
    private static final GeometryFactory FACTORY = new GeometryFactory(new PrecisionModel(PrecisionModel.FLOATING), 4326);

    private final STRtree tree = new STRtree();

    public StrTreeGeofenceIndex(List<Geofence> geofences) {
        Set<String> seen = new HashSet<>();
        PreparedGeometryFactory preparer = new PreparedGeometryFactory();

        for(Geofence geofence : geofences) {
            // 계약: id 중복 없음. 결과마다 거르지 않고 만들 때 한 번 막는다
            if (!seen.add(geofence.id())) {
                throw new IllegalArgumentException("duplicate geofence id: " + geofence.id());
            }
            // prepare는 비용이 크니 여기서 한 번만. 질의 때마다 하면 오히려 느려진다
            PreparedGeometry prepared = preparer.create(geofence.geometry());
            // 목차에는 폴리곤을 감싸는 사각형(envelope)을 넣는다
            tree.insert(geofence.geometry().getEnvelopeInternal(), new Entry(geofence.id(), prepared));
        }

        // 생성자에서 미리 짓는다. 이후엔 읽기만 하므로 여러 스레드가 동시에 질의해도 안전
        tree.build();
    }

    @Override
    public List<String> containing(double lat, double lon) {
        // JTS 좌표는 x = 경도(lon), y = 위도(lat). 순서를 바꾸면 거의 전부 틀린다
        Point point = FACTORY.createPoint(new Coordinate(lon, lat));

        // 1단계 거르기: 점이 bbox 안에 드는 후보만 (경계 위도 포함)
        @SuppressWarnings("unchecked")
        List<Entry> candidates = tree.query(point.getEnvelopeInternal());

        // 2단계 정밀 판정: bbox 안이어도 폴리곤 밖일 수 있으니 covers로 다시 본다
        List<String> result = new ArrayList<>();
        for (Entry entry : candidates) {
            if (entry.geometry().covers(point)) {
                result.add(entry.id());
            }
        }

        // 계약: id 순(String 자연 순서), 수정 불가
        result.sort(null);
        return List.copyOf(result);
    }
}
