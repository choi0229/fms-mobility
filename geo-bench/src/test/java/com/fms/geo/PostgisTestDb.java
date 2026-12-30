package com.fms.geo;

import java.sql.Connection;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

final class PostgisTestDb {

    private static HikariDataSource dataSource;

    private PostgisTestDb() {}

    static synchronized DataSource dataSource() {
        if (dataSource == null) {
            HikariConfig config = new HikariConfig();
            // docker-compose가 컨테이너 5432를 맥의 5440으로 열어 둔다
            config.setJdbcUrl(System.getProperty("geo.db.url", "jdbc:postgresql://localhost:5440/fms"));
            config.setUsername(System.getProperty("geo.db.user", "root"));
            config.setPassword(System.getProperty("geo.db.password", "rootpassword"));
            config.setMaximumPoolSize(4);
            config.setInitializationFailTimeout(-1); // DB가 없어도 풀 생성에서 바로 죽지 않게
            config.setConnectionTimeout(2000);       // 연결이 안 되면 30초 대신 2초 만에 포기
            dataSource = new HikariDataSource(config);
        }
        return dataSource;
    }

    // Docker가 꺼져 있으면 false → 테스트를 실패 대신 SKIPPED로
    static boolean available() {
        try (Connection conn = dataSource().getConnection()) {
            return conn.isValid(2);
        } catch (Exception e) {
            System.out.println("[geo-db] 연결 실패: " + e.getMessage());
            return false;
        }
    }
}