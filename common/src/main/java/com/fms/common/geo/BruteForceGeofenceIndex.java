package com.fms.common.geo;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 모든 주차장을 하나씩 검사하는 기준선 구현. 실험 4-A에서 공간 인덱스와 결과·성능을 비교하는 기준이다.
 *
 * 판정 기준: 경계 위의 점도 안으로 본다(covers). 다른 구현체(STRtree, H3, PostGIS)도 같은 기준을 따라야 한다.
 * 좌표: WGS84(EPSG:4326), JTS의 x = 경도, y = 위도.
 */
public class BruteForceGeofenceIndex implements GeofenceIndex{

    public static final int WGS84 = 4326;

    private final GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), WGS84);
    private final List<Geofence> geofences;

    public BruteForceGeofenceIndex(List<Geofence> geofences) {
        this.geofences = List.copyOf(geofences);
    }

    @Override
    public Set<String> containing(double lat, double lon) {
        Point point = geometryFactory.createPoint(new Coordinate(lon, lat));
        Set<String> result = new HashSet<>();
        for (Geofence geofence : geofences) {
            if (geofence.polygon().covers(point)) {
                result.add(geofence.id());
            }
        }
        return result;
    }
}
