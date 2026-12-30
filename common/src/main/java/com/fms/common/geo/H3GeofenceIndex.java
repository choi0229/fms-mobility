package com.fms.common.geo;

import com.uber.h3core.H3Core;
import com.uber.h3core.PolygonToCellsFlags;
import com.uber.h3core.util.LatLng;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;

import java.util.*;

public final class H3GeofenceIndex implements GeofenceIndex{

    // 셀을 고르는 기준. CENTER는 일부러 틀려 보려고 남겨 둔다
    public enum Mode {
        CENTER(PolygonToCellsFlags.containment_center),          // 셀 중심이 폴리곤 안인 셀만
        OVERLAPPING(PolygonToCellsFlags.containment_overlapping); // 폴리곤과 조금이라도 만나는 셀 전부

        private final PolygonToCellsFlags flags;
        Mode(PolygonToCellsFlags flags) { this.flags = flags; }
    }

    private record Entry(String id, PreparedGeometry geometry) {}

    private static final GeometryFactory FACTORY =
            new GeometryFactory(new PrecisionModel(PrecisionModel.FLOATING), 4326);

    private final H3Core h3;
    private final int resolution;
    // 셀 번호 → 그 셀과 만나는 주차장들 (H3판 "목차")
    private final Map<Long, List<Entry>> cells = new HashMap<>();

    public H3GeofenceIndex(List<Geofence> geofences, int resolution, Mode mode) {
        this.resolution = resolution;
        try {
            this.h3 = H3Core.newInstance(); // 네이티브 라이브러리 로드. 한 번만 만든다
        } catch (Exception e) {
            throw new IllegalStateException("H3 native library load failed", e);
        }

        Set<String> seen = new HashSet<>();
        PreparedGeometryFactory preparer = new PreparedGeometryFactory();

        for(Geofence geofence : geofences) {
            if(!seen.add(geofence.id())) {
                throw new IllegalArgumentException("duplicate geofence id: " + geofence.id());
            }
            Entry entry = new Entry(geofence.id(), preparer.create(geofence.geometry()));

            // 이 주차장이 걸치는 셀 모으기. Set이라 조각끼리 같은 셀이 겹쳐도 한 번만
            Set<Long> covered = new HashSet<>();
            Geometry geometry = geofence.geometry();
            // H3 입력은 폴리곤 1개 → MultiPolygon은 조각마다 따로 (Polygon이면 조각 1개)
            for (int i = 0; i < geometry.getNumGeometries(); i++) {
                Polygon piece = (Polygon) geometry.getGeometryN(i);
                List<LatLng> shell = toLatLng(piece.getExteriorRing());
                List<List<LatLng>> holes = new ArrayList<>();
                for (int h = 0; h < piece.getNumInteriorRing(); h++) {
                    holes.add(toLatLng(piece.getInteriorRingN(h)));
                }
                covered.addAll(h3.polygonToCellsExperimental(shell, holes, resolution, mode.flags));
            }

            for (Long cell : covered) {
                cells.computeIfAbsent(cell, k -> new ArrayList<>()).add(entry);
            }
        }
    }

    // JTS는 x = 경도, y = 위도. H3 LatLng는 (위도, 경도) 순서라 뒤집어 넣는다
    private static List<LatLng> toLatLng(LineString ring) {
        List<LatLng> out = new ArrayList<>();
        for (Coordinate c : ring.getCoordinates()) {
            out.add(new LatLng(c.y, c.x));
        }
        return out;
    }

    @Override
    public List<String> containing(double lat, double lon) {
        // 1단계 거르기: 점이 속한 셀 하나 → 그 셀의 후보
        long cell = h3.latLngToCell(lat, lon, resolution);
        List<Entry> candidates = cells.get(cell);
        if (candidates == null) {
            return List.of();
        }

        // 2단계 정밀 판정: 같은 셀이라도 폴리곤 밖일 수 있다
        Point point = FACTORY.createPoint(new Coordinate(lon, lat));
        List<String> result = new ArrayList<>();
        for (Entry entry : candidates) {
            if (entry.geometry().covers(point)) {
                result.add(entry.id());
            }
        }
        result.sort(null);
        return List.copyOf(result);
    }

    // 벤치마크 보고용: 셀 개수, 셀 하나의 최대 후보 수
    public int cellCount() { return cells.size(); }

    public int maxCandidatesPerCell() {
        return cells.values().stream().mapToInt(List::size).max().orElse(0);
    }
}
