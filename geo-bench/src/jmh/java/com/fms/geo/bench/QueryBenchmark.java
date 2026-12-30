package com.fms.geo.bench;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.infra.ThreadParams;

import com.fms.common.geo.GeofenceIndex;

/**
 * 질의 벤치마크. 한 op = 질의 점 1개에 대한 containing().
 * - 점: queries.csv의 kind 점 배열을 차례로 돈다(끝나면 처음으로). 같은 점 반복을 피한다
 * - 스레드마다 커서를 따로 두고, 시작 위치를 배열 길이 / 스레드 수 간격으로 나눈다
 * - 결과 리스트는 Blackhole로
 * 모드·fork·반복·스레드는 명령줄로 준다 (bench/geo/bench.sh)
 */
@State(Scope.Benchmark)
public class QueryBenchmark {

    @Param({"seoul-bruteforce", "seoul-strtree", "seoul-h3-10", "seoul-h3-11", "seoul-h3-12", "seoul-postgis",
            "korea-strtree", "korea-h3-10", "korea-h3-11", "korea-h3-12", "korea-postgis"})
    public String target;

    @Param({"uniform", "inside", "near"})
    public String kind;

    private Targets.Built built;
    private GeofenceIndex index;
    double[] lat;
    double[] lon;

    @Setup(Level.Trial)
    public void setup(BenchmarkParams params) {
        built = Targets.create(target, params.getThreads()); // PostGIS 풀 크기 = 스레드 수
        index = built.index();
        double[][] p = BenchData.pointsOf(kind);
        lat = p[0];
        lon = p[1];
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        built.close();
    }

    @State(Scope.Thread)
    public static class Cursor {
        int i;

        @Setup(Level.Trial)
        public void setup(QueryBenchmark b, ThreadParams t) {
            i = (int) ((long) b.lat.length * t.getThreadIndex() / t.getThreadCount());
        }
    }

    @Benchmark
    public void query(Cursor c, Blackhole bh) {
        int i = c.i;
        bh.consume(index.containing(lat[i], lon[i]));
        c.i = (i + 1 == lat.length) ? 0 : i + 1;
    }
}
