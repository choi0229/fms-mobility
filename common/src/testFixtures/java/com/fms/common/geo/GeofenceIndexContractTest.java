package com.fms.common.geo;

import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Polygon;

import java.util.List;

import static com.fms.common.geo.GeofenceFixtures.diamond;
import static com.fms.common.geo.GeofenceFixtures.lShape;
import static com.fms.common.geo.GeofenceFixtures.multi;
import static com.fms.common.geo.GeofenceFixtures.square;
import static com.fms.common.geo.GeofenceFixtures.squarePolygon;
import static com.fms.common.geo.GeofenceFixtures.withHole;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link GeofenceIndex} 구현체 공통 계약. 구현체마다 상속해서 {@link #create}만 채운다.
 * 정렬(String 자연 순서), 중복 없음, 수정 불가, 변·꼭짓점 covers, 빈 결과, MultiPolygon·구멍.
 *
 * 경계 위 점은 도형의 좌표를 그대로 써서 만든다(따로 계산한 double은 경계에서 1ulp 벗어날 수 있다).
 */
public abstract class GeofenceIndexContractTest {

    protected abstract GeofenceIndex create(List<Geofence> geofences);

    private static final double LAT = 37.5;
    private static final double LON = 127.0;
    private static final double HALF = 0.001;

    @Test
    void 겹친_주차장은_모두_id_순으로_돌려준다() {
        // 정렬을 빼면 결과가 넣은 순서나 위치 순서를 따른다. 둘 다 id 순과 다르게 만든다
        //   넣은 순서: id 역순 e, d, c, b, a
        //   위치(경도·위도 모두) 작은 쪽부터: c, a, e, b, d   (STRtree는 만들 때 위치로 정렬한다)
        double step = HALF / 10;
        GeofenceIndex index = create(List.of(
                square("e", LAT + 2 * step, LON + 2 * step, HALF),
                square("d", LAT + 4 * step, LON + 4 * step, HALF),
                square("c", LAT, LON, HALF),
                square("b", LAT + 3 * step, LON + 3 * step, HALF),
                square("a", LAT + step, LON + step, HALF)));

        assertThat(index.containing(LAT + 2 * step, LON + 2 * step)).containsExactly("a", "b", "c", "d", "e");
    }

    @Test
    void id_순서는_String_자연_순서다() {
        GeofenceIndex index = create(List.of(
                square("9", LAT, LON, HALF),
                square("10", LAT, LON, HALF)));

        assertThat(index.containing(LAT, LON)).containsExactly("10", "9");
    }

    @Test
    void 꼭짓점_위의_점을_덮는다() {
        Polygon p = squarePolygon(LAT, LON, HALF);
        GeofenceIndex index = create(List.of(new Geofence("p1", "p1", p)));

        for (Coordinate c : p.getExteriorRing().getCoordinates()) {
            assertThat(index.containing(c.y, c.x)).as("꼭짓점 %s", c).containsExactly("p1");
        }
    }

    @Test
    void 변_위의_점을_덮는다() {
        // 세로 변(x 같음)과 가로 변(y 같음)의 가운데: 한 좌표는 꼭짓점과 같은 double이라 정확히 변 위
        Polygon p = squarePolygon(LAT, LON, HALF);
        Coordinate[] c = p.getExteriorRing().getCoordinates();
        GeofenceIndex index = create(List.of(new Geofence("p1", "p1", p)));

        assertThat(index.containing((c[1].y + c[2].y) / 2, c[1].x)).as("오른쪽 변").containsExactly("p1");
        assertThat(index.containing(c[0].y, (c[0].x + c[1].x) / 2)).as("아래 변").containsExactly("p1");
    }

    @Test
    void 덮는_주차장이_없으면_빈_리스트() {
        GeofenceIndex index = create(List.of(square("p1", LAT, LON, HALF)));

        assertThat(index.containing(LAT + 0.1, LON)).isEmpty();
        assertThat(index.containing(LAT + HALF * 1.5, LON)).as("bbox 바로 밖").isEmpty();
    }

    @Test
    void bbox_안이어도_45도_기운_사각형_밖이면_덮지_않는다() {
        // 마름모의 bbox는 중심 ± HALF 정사각형. 모서리 쪽 (±0.8, ±0.8)은 bbox 안, 마름모 밖(|x| + |y| = 1.6 > 1)
        GeofenceIndex index = create(List.of(diamond("d", LAT, LON, HALF)));
        double off = HALF * 0.8;

        assertThat(index.containing(LAT, LON)).as("가운데").containsExactly("d");
        assertThat(index.containing(LAT + off, LON + off)).as("오른쪽 위 모서리 쪽").isEmpty();
        assertThat(index.containing(LAT + off, LON - off)).as("왼쪽 위 모서리 쪽").isEmpty();
        assertThat(index.containing(LAT - off, LON + off)).as("오른쪽 아래 모서리 쪽").isEmpty();
        assertThat(index.containing(LAT - off, LON - off)).as("왼쪽 아래 모서리 쪽").isEmpty();
    }

    @Test
    void bbox_안이어도_L자의_빈_곳이면_덮지_않는다() {
        // L자의 bbox는 중심 ± HALF 정사각형. 오른쪽 위 4분의 1이 비어 있다
        GeofenceIndex index = create(List.of(lShape("l", LAT, LON, HALF)));
        double half = HALF / 2;

        assertThat(index.containing(LAT + half, LON + half)).as("빈 곳 (오른쪽 위)").isEmpty();
        assertThat(index.containing(LAT - half, LON + half)).as("오른쪽 아래 팔").containsExactly("l");
        assertThat(index.containing(LAT + half, LON - half)).as("왼쪽 위 팔").containsExactly("l");
        assertThat(index.containing(LAT, LON)).as("오목한 꼭짓점").containsExactly("l");
    }

    @Test
    void 지오펜스가_없어도_빈_리스트() {
        assertThat(create(List.of()).containing(LAT, LON)).isEmpty();
    }

    @Test
    void 결과는_수정할_수_없다() {
        GeofenceIndex index = create(List.of(square("p1", LAT, LON, HALF)));

        assertThatThrownBy(() -> index.containing(LAT, LON).add("x"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> index.containing(LAT + 0.1, LON).add("x"))
                .as("빈 결과도")
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void id가_겹치면_만들_때_거부한다() {
        assertThatThrownBy(() -> create(List.of(
                square("p1", LAT, LON, HALF),
                square("p1", LAT + 0.1, LON, HALF))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void MultiPolygon의_조각이_만나는_꼭짓점에서도_id는_한_번() {
        // 두 조각이 한 꼭짓점(LAT + HALF, LON + HALF)에서만 만난다. 조각마다 색인하는 구현은 두 번 낼 수 있다
        Polygon left = squarePolygon(LAT, LON, HALF);
        Polygon right = squarePolygon(LAT + 2 * HALF, LON + 2 * HALF, HALF);
        GeofenceIndex index = create(List.of(multi("m", left, right)));
        Coordinate shared = left.getExteriorRing().getCoordinateN(2);

        assertThat(index.containing(shared.y, shared.x)).containsExactly("m");
        assertThat(index.containing(LAT + 2 * HALF, LON + 2 * HALF)).as("두 번째 조각 안").containsExactly("m");
    }

    @Test
    void 구멍_안은_덮지_않고_구멍_경계는_덮는다() {
        Geofence g = withHole("h", LAT, LON, HALF, HALF / 2);
        GeofenceIndex index = create(List.of(g));
        Coordinate holeCorner = ((Polygon) g.geometry()).getInteriorRingN(0).getCoordinateN(0);

        assertThat(index.containing(LAT, LON)).as("구멍 가운데").isEmpty();
        assertThat(index.containing(holeCorner.y, holeCorner.x)).as("구멍 꼭짓점").containsExactly("h");
        assertThat(index.containing(LAT + HALF * 0.75, LON)).as("구멍과 바깥 사이").containsExactly("h");
    }
}
