package com.fms.common.geo;

import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;

import java.util.Objects;

/**
 * 주차장 하나. 좌표계는 WGS84(x = 경도, y = 위도)로 통일한다.
 * 도형은 Polygon 또는 MultiPolygon이다. 실제 주차장(OSM)에는 조각이 여러 개인 면과 구멍 있는 면이 있다.
 */
public record Geofence(
        String id,
        String name,
        Geometry geometry
) {
    public Geofence {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(geometry, "geometry");
        if (!(geometry instanceof Polygon || geometry instanceof MultiPolygon)) {
            throw new IllegalArgumentException("Polygon 또는 MultiPolygon만 된다: " + id + " " + geometry.getGeometryType());
        }
    }
}
