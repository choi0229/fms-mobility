package com.fms.common.geo;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 모든 주차장을 하나씩 검사하는 기준선 구현. 실험 4-A에서 공간 인덱스와 결과·성능을 비교하는 기준이다.
 * 계약(covers, 4326, id 순 정렬)은 {@link GeofenceIndex}를 따른다.
 */
public class BruteForceGeofenceIndex implements GeofenceIndex {

    public static final int WGS84 = 4326;

    private final GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(PrecisionModel.FLOATING), WGS84);
    private final List<Geofence> geofences;

    public BruteForceGeofenceIndex(List<Geofence> geofences) {
        this.geofences = List.copyOf(geofences);
        requireUniqueIds(this.geofences);
    }

    @Override
    public List<String> containing(double lat, double lon) {
        Point point = geometryFactory.createPoint(new Coordinate(lon, lat));
        List<String> result = new ArrayList<>();
        for (Geofence geofence : geofences) {
            if (geofence.geometry().covers(point)) {
                result.add(geofence.id());
            }
        }
        result.sort(null);
        return List.copyOf(result);
    }

    // id가 겹치면 "중복 없음" 계약이 깨지고, 진입·이탈 이벤트가 한 주차장에 두 번 생긴다
    static void requireUniqueIds(List<Geofence> geofences) {
        Set<String> seen = new HashSet<>();
        for (Geofence geofence : geofences) {
            if (!seen.add(geofence.id())) {
                throw new IllegalArgumentException("지오펜스 id 중복: " + geofence.id());
            }
        }
    }
}
