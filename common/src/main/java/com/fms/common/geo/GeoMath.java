package com.fms.common.geo;

/**
 * 짧은 거리(수 km)용 근사 계산. 위도 1도 ≈ 111.32km, 경도 1도는 위도에 따라 cos(위도)만큼 줄어든다.
 * 시뮬레이션 경로 생성용이며, 거리 판정이 정확해야 하는 곳(히스테리시스)에서는 미터 좌표계를 쓴다.
 */
public class GeoMath {

    public static final double METERS_PER_DEGREE_LAT = 111_320.0;

    private GeoMath() {

    }

    public static double metersToLat(double meters) {
        return meters / METERS_PER_DEGREE_LAT;
    }

    public static double metersToLon(double meters, double atLat) {
        return meters / (METERS_PER_DEGREE_LAT * Math.cos(Math.toRadians(atLat)));
    }

    public static double distanceMeters(double lat1, double lon1, double lat2, double lon2) {
        double dy = (lat2 - lat1) * METERS_PER_DEGREE_LAT;
        double dx = (lon2 - lon1) * METERS_PER_DEGREE_LAT * Math.cos(Math.toRadians((lat1 + lat2) / 2));
        return Math.sqrt(dx * dx + dy * dy);
    }
}
