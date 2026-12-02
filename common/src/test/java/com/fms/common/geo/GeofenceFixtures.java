package com.fms.common.geo;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;

/** 테스트용 정사각형 주차장. 중심(위도, 경도)에서 위아래·좌우로 half도 만큼 */
public final class GeofenceFixtures {

    private static final GeometryFactory FACTORY = new GeometryFactory(new PrecisionModel(), BruteForceGeofenceIndex.WGS84);

    private GeofenceFixtures() {
    }

    public static Geofence square(String id, double centerLat, double centerLon, double half) {
        return new Geofence(id, id, FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(centerLon - half, centerLat - half),
                new Coordinate(centerLon + half, centerLat - half),
                new Coordinate(centerLon + half, centerLat + half),
                new Coordinate(centerLon - half, centerLat + half),
                new Coordinate(centerLon - half, centerLat - half)   // 시작점으로 닫아야 함
        }));
    }
}