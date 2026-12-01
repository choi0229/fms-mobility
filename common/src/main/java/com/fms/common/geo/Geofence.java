package com.fms.common.geo;

import org.locationtech.jts.geom.Polygon;

/** 주차장 하나. 좌표계는 WGS84(x = 경도, y = 위도)로 통일한다. */
public record Geofence(
        String id,
        String name,
        Polygon polygon
) {
}
