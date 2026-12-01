package com.fms.common.geo;

import java.util.Set;

/**
 * "이 점을 포함하는 지오펜스는?" 질의.
 * 1차는 단순 구현(전체 순회 또는 JTS STRtree) 하나로 시작하고,
 * geo-bench에서 Redis GEO / H3 / PostGIS 구현체를 비교한 뒤 이긴 쪽을 꽂는다.
 */
public interface GeofenceIndex {

    Set<String> containing(double lat, double lon);
}
