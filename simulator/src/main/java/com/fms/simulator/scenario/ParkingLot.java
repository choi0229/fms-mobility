package com.fms.simulator.scenario;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.Geofence;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;

import java.util.List;

/**
 * 최소판 시나리오용 정사각형 주차장. 중심에서 상하좌우로 halfMeters.
 * OSM 실제 주차장 폴리곤으로 바꾸기 전까지 쓴다.
 */
public record ParkingLot(
        String id,
        double lat,
        double lon,
        double halfMeters
) {
    private static final GeometryFactory FACTORY = new GeometryFactory(new PrecisionModel(), BruteForceGeofenceIndex.WGS84);

    public static List<ParkingLot> defaults() {
        return List.of(
                new ParkingLot("parking-gangnam", 37.4979, 127.0276, 40),
                new ParkingLot("parking-yeoksam", 37.5006, 127.0364, 40)
        );
    }

    public Geofence toGeofence() {
        double dLat = GeoMath.metersToLat(halfMeters);
        double dLon = GeoMath.metersToLon(halfMeters, lat);
        return new Geofence(id, id, FACTORY.createPolygon(new Coordinate[]{
                new Coordinate(lon - dLon, lat - dLat),
                new Coordinate(lon + dLon, lat - dLat),
                new Coordinate(lon + dLon, lat + dLat),
                new Coordinate(lon - dLon, lat + dLat),
                new Coordinate(lon - dLon, lat - dLat)
        }));
    }
}
