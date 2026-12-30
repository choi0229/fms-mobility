package com.fms.common.geo;

import java.util.List;

/**
 * "이 점을 덮는 지오펜스는?" 질의. 구현체(BruteForce, STRtree, H3, PostGIS)는 모두 같은 결과를 내야 한다.
 *
 * 계약
 *   - 판정: covers. 경계 위의 점도 안으로 본다.
 *   - 좌표: WGS84(EPSG:4326), PrecisionModel FLOATING. JTS의 x = 경도, y = 위도.
 *   - 반환: 점을 덮는 지오펜스 id 전부. id 오름차순(String 자연 순서), 중복 없음, 수정 불가. 없으면 빈 리스트.
 *     겹친 주차장에서는 여러 개가 나온다.
 */
public interface GeofenceIndex {

    List<String> containing(double lat, double lon);
}
