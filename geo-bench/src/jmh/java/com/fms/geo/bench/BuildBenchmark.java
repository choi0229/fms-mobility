package com.fms.geo.bench;

import com.fms.common.geo.Geofence;
import com.zaxxer.hikari.HikariDataSource;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 만들기 벤치마크. 한 op = 주차장 목록(이미 메모리에 읽은 것)으로 인덱스 1개 만들기. SingleShotTime.
 * - GeoJSON 읽기는 넣지 않는다 (setup에서 한 번)
 * - postgis: load() = 테이블 DROP·CREATE, WKB batch INSERT, GiST, ANALYZE.
 *   질의 벤치마크와 다른 테이블(geo_test.bench_build_seoul / geo_test.bench_build_korea)에 한다
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class BuildBenchmark {

    @Param({"seoul-bruteforce", "seoul-strtree", "seoul-h3-10", "seoul-h3-11", "seoul-h3-12", "seoul-postgis",
            "korea-strtree", "korea-h3-10", "korea-h3-11", "korea-h3-12", "korea-postgis"})
    public String target;

    private List<Geofence> geofences;
    private HikariDataSource pool;
    private String impl;
    private String table;

    @Setup(Level.Trial)
    public void setup() {
        impl = Targets.impl(target);
        geofences = BenchData.geofences(Targets.dataset(target));
        if (impl.equals("postgis")) {
            pool = Targets.dataSource(1);
            table = "geo_test.bench_build_" + Targets.dataset(target);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        if (pool != null) {
            pool.close();
        }
    }

    @Benchmark
    public Object build() {
        return Targets.build(impl, geofences, pool, table);
    }
}
