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

    /** 45° 기운 정사각형(마름모). 꼭짓점이 중심에서 위아래·좌우로 half. bbox의 네 모서리 쪽은 비어 있다 */
    public static Geofence diamond(String id, double centerLat, double centerLon, double half) {
        return new Geofence(id, id, FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(centerLon, centerLat - half),
                new Coordinate(centerLon + half, centerLat),
                new Coordinate(centerLon, centerLat + half),
                new Coordinate(centerLon - half, centerLat),
                new Coordinate(centerLon, centerLat - half)
        }));
    }

    /** L자(오목) 폴리곤. 정사각형(half)에서 오른쪽 위 4분의 1을 뺐다. 오목한 꼭짓점이 중심(centerLat, centerLon) */
    public static Geofence lShape(String id, double centerLat, double centerLon, double half) {
        return new Geofence(id, id, FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(centerLon - half, centerLat - half),
                new Coordinate(centerLon + half, centerLat - half),
                new Coordinate(centerLon + half, centerLat),
                new Coordinate(centerLon, centerLat),
                new Coordinate(centerLon, centerLat + half),
                new Coordinate(centerLon - half, centerLat + half),
                new Coordinate(centerLon - half, centerLat - half)
        }));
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
