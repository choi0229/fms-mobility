package com.fms.geo.bench;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.geo.H3GeofenceIndex;
import com.fms.common.geo.StrTreeGeofenceIndex;
import com.fms.geo.PostgisGeofenceIndex;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * 벤치마크 대상 이름 → 인덱스. 질의 벤치마크·정확도 확인·메모리 측정이 모두 이 클래스로 만든다.
 *
 * 이름: {seoul|korea}-{bruteforce|strtree|h3-10|h3-11|h3-12|postgis}
 * - H3는 모두 OVERLAPPING
 * - postgis
 *   - seoul: load()로 geo_test.bench_seoul에 적재(WKB → GiST → ANALYZE)한 뒤 그 테이블에 질의
 *   - korea: load() 없이 geo.parking_lot(전국 47,305, GiST = bench/geo/gist.sql)에 질의
 *   - 연결 풀(HikariCP) 크기 = poolSize (질의 벤치마크에서는 JMH 스레드 수)
 */
public final class Targets {

    public static final List<String> QUERY_TARGETS = List.of(
            "seoul-bruteforce", "seoul-strtree", "seoul-h3-10", "seoul-h3-11", "seoul-h3-12", "seoul-postgis",
            "korea-strtree", "korea-h3-10", "korea-h3-11", "korea-h3-12", "korea-postgis");

    static final String SEOUL_TABLE = "geo_test.bench_seoul";
    static final String KOREA_TABLE = "geo.parking_lot";
    static final String KOREA_GIST = "parking_lot_geom_gist";

    private Targets() {
    }

    /** 인덱스와, 닫아야 하는 자원(연결 풀). 자원이 없으면 null */
    public record Built(String target, GeofenceIndex index, HikariDataSource pool) implements AutoCloseable {
        @Override
        public void close() {
            if (pool != null) {
                pool.close();
            }
        }
    }

    public static String dataset(String target) {
        return target.substring(0, target.indexOf('-'));
    }

    public static String impl(String target) {
        return target.substring(target.indexOf('-') + 1);
    }

    /** 질의용 인덱스. 주차장은 BenchData에서 읽는다 */
    public static Built create(String target, int poolSize) {
        String impl = impl(target);
        if (impl.equals("postgis")) {
            HikariDataSource pool = dataSource(poolSize);
            if (dataset(target).equals("korea")) {
                requireKoreaGist(pool);
                return new Built(target, new PostgisGeofenceIndex(pool, KOREA_TABLE), pool);
            }
            return new Built(target, PostgisGeofenceIndex.load(pool, SEOUL_TABLE, BenchData.geofences("seoul")), pool);
        }
        return new Built(target, build(impl, BenchData.geofences(dataset(target)), null, null), null);
    }

    /**
     * 만들기만. 만들기 벤치마크와 create()가 쓴다.
     * postgis는 table에 load()한다 (만들기 벤치마크: geo_test.bench_build_seoul / geo_test.bench_build_korea)
     */
    public static GeofenceIndex build(String impl, List<Geofence> geofences, DataSource ds, String table) {
        return switch (impl) {
            case "bruteforce" -> new BruteForceGeofenceIndex(geofences);
            case "strtree" -> new StrTreeGeofenceIndex(geofences);
            case "h3-10" -> new H3GeofenceIndex(geofences, 10, H3GeofenceIndex.Mode.OVERLAPPING);
            case "h3-11" -> new H3GeofenceIndex(geofences, 11, H3GeofenceIndex.Mode.OVERLAPPING);
            case "h3-12" -> new H3GeofenceIndex(geofences, 12, H3GeofenceIndex.Mode.OVERLAPPING);
            case "postgis" -> PostgisGeofenceIndex.load(ds, table, geofences);
            default -> throw new IllegalArgumentException("impl: " + impl);
        };
    }

    // 테스트(PostgisTestDb)와 같은 접속 정보. docker compose가 컨테이너 5432를 호스트 5440으로 연다
    public static HikariDataSource dataSource(int poolSize) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(System.getProperty("geo.db.url", "jdbc:postgresql://localhost:5440/fms"));
        config.setUsername(System.getProperty("geo.db.user", "root"));
        config.setPassword(System.getProperty("geo.db.password", "rootpassword"));
        config.setMaximumPoolSize(poolSize);
        config.setMinimumIdle(poolSize);
        return new HikariDataSource(config);
    }

    // 전국 질의는 gist.sql로 만든 GiST가 있어야 한다. 없으면 측정하지 않는다
    private static void requireKoreaGist(DataSource ds) {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM pg_indexes WHERE schemaname = 'geo'"
                     + " AND tablename = 'parking_lot' AND indexname = '" + KOREA_GIST + "'")) {
            rs.next();
            if (rs.getInt(1) != 1) {
                throw new IllegalStateException(KOREA_TABLE + "에 " + KOREA_GIST + " 없음 (bench/geo/gist.sql)");
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
