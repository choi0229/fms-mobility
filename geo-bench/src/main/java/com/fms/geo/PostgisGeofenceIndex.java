package com.fms.geo;

import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import org.locationtech.jts.io.WKBWriter;

import javax.sql.DataSource;
import java.sql.*;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

public final class PostgisGeofenceIndex implements GeofenceIndex {

    // 테이블 이름은 SQL에 문자열로 들어가므로 형식을 제한한다 (SQL 주입 방지)
    private static final Pattern TABLE_NAME =
            Pattern.compile("[a-z_][a-z0-9_]*(\\.[a-z_][a-z0-9_]*)?");

    private final DataSource dataSource;
    private final String sql;

    public PostgisGeofenceIndex(DataSource dataSource, String table) {
        requireTableName(table);
        this.dataSource = dataSource;
        // ST_Covers: GiST로 bbox 후보를 거른 뒤 정밀 판정 (STRtree와 같은 두 단계)
        // ST_MakePoint(x, y) = (경도, 위도). id::text로 정수 id도 문자열로 맞춘다
        this.sql = "SELECT id::text FROM " + table
                + " WHERE ST_Covers(geom, ST_SetSRID(ST_MakePoint(?, ?), 4326))";
    }

    // 받은 주차장으로 테이블을 새로 만들고 GiST까지 지은 뒤 인덱스를 돌려준다
    public static PostgisGeofenceIndex load(DataSource dataSource, String table, List<Geofence> geofences) {
        requireTableName(table);
        requireUniqueIds(geofences); // PK 위반 대신 다른 구현과 같은 예외를 낸다

        try (Connection conn = dataSource.getConnection()) {
            try (Statement st = conn.createStatement()) {
                if(table.contains(".")) {
                    st.execute("CREATE SCHEMA IF NOT EXISTS " + table.substring(0, table.indexOf('.')));
                }
                st.execute("DROP TABLE IF EXISTS " + table);
                // Polygon·MultiPolygon이 섞여 들어오므로 타입은 Geometry
                st.execute("CREATE TABLE " + table + " (id text PRIMARY KEY, geom geometry(Geometry, 4326) NOT NULL)");
            }

            // WKB(바이너리)로 넣어 좌표가 문자열 변환 없이 비트 그대로 들어가게 한다
            WKBWriter wkb = new WKBWriter(2);
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO " + table + " (id, geom) VALUES (?, ST_GeomFromWKB(?, 4326))"
            )){
                for (Geofence g : geofences) {
                    ps.setString(1, g.id());
                    ps.setBytes(2, wkb.write(g.geometry()));
                    ps.addBatch();
                }
                ps.executeBatch();
            }

            try (Statement st = conn.createStatement()) {
                st.execute("CREATE INDEX ON " + table + " USING GIST (geom)");
                st.execute("ANALYZE " + table); // 통계가 없으면 GiST를 안 쓸 수 있다
            }
        } catch (SQLException e) {
            throw new IllegalStateException("failed to load " + table, e);
        }
        return new PostgisGeofenceIndex(dataSource, table);
    }

    @Override
    public List<String> containing(double lat, double lon) {
        List<String> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setDouble(1, lon); // x = 경도
            ps.setDouble(2, lat); // y = 위도
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(rs.getString(1));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("covers query failed", e);
        }
        // SQL ORDER BY에 맡기지 않는다: 정수 id면 숫자 순, text면 DB collation 순이라
        // Java String 순과 다를 수 있다. 계약대로 Java에서 정렬한다
        result.sort(null);
        return List.copyOf(result);
    }

    private static void requireTableName(String table) {
        if (!TABLE_NAME.matcher(table).matches()) {
            throw new IllegalArgumentException("invalid table name: " + table);
        }
    }

    private static void requireUniqueIds(List<Geofence> geofences) {
        Set<String> seen = new HashSet<>();
        for (Geofence g : geofences) {
            if (!seen.add(g.id())) {
                throw new IllegalArgumentException("duplicate geofence id: " + g.id());
            }
        }
    }
}
