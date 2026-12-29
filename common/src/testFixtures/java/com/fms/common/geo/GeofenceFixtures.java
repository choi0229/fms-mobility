package com.fms.common.geo;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;

/** 테스트용 주차장. 중심(위도, 경도)에서 위아래·좌우로 half도 만큼 */
public final class GeofenceFixtures {

    public static final GeometryFactory FACTORY = new GeometryFactory(new PrecisionModel(PrecisionModel.FLOATING), BruteForceGeofenceIndex.WGS84);

    private GeofenceFixtures() {
    }

    public static Geofence square(String id, double centerLat, double centerLon, double half) {
        return new Geofence(id, id, squarePolygon(centerLat, centerLon, half));
    }

    public static Polygon squarePolygon(double centerLat, double centerLon, double half) {
        return FACTORY.createPolygon(ring(centerLat, centerLon, half));
    }

    /** 정사각형 두 개를 한 지오펜스로 (MultiPolygon) */
    public static Geofence multi(String id, Polygon... parts) {
        return new Geofence(id, id, FACTORY.createMultiPolygon(parts));
    }

    /** 바깥 정사각형(half)에 안쪽 정사각형(holeHalf) 구멍 */
    public static Geofence withHole(String id, double centerLat, double centerLon, double half, double holeHalf) {
        return new Geofence(id, id, FACTORY.createPolygon(ring(centerLat, centerLon, half),
                new LinearRing[]{ring(centerLat, centerLon, holeHalf)}));
    }

    private static LinearRing ring(double centerLat, double centerLon, double half) {
        return FACTORY.createLinearRing(new Coordinate[]{
                new Coordinate(centerLon - half, centerLat - half),
                new Coordinate(centerLon + half, centerLat - half),
                new Coordinate(centerLon + half, centerLat + half),
                new Coordinate(centerLon - half, centerLat + half),
                new Coordinate(centerLon - half, centerLat - half)   // 시작점으로 닫아야 함
        });
    }
}
