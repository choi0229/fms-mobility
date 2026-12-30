package com.fms.geo.bench;

import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.geo.H3GeofenceIndex;
import org.openjdk.jol.info.GraphLayout;
import org.openjdk.jol.vm.VM;

import java.util.List;

/**
 * 인덱스 객체 그래프 크기 (JOL GraphLayout). PostGIS는 대상이 아니다 (DB 크기는 bench.sh가 SQL로 잰다).
 * - 인덱스: 인덱스 객체에서 닿는 모든 객체. 입력 도형(Geometry)도 인덱스가 붙잡고 있으면 들어간다
 * - 인덱스 - 입력: (인덱스와 입력 List<Geofence>를 한 번에 걸은 합집합 크기) - (입력 크기).
 *   GraphLayout.subtract는 객체 주소로 맞추므로 두 번 걷는 사이 GC가 객체를 옮기면 틀린 값이 나온다. 그래서 쓰지 않는다.
 *   입력 그래프는 잴 때마다 다시 걷는다
 * - static 필드(FACTORY 등)는 GraphLayout이 따라가지 않는다
 * - H3Core의 네이티브(C) 메모리는 Java 힙이 아니라서 JOL에 잡히지 않는다
 * - 만든 직후와, 질의 점 94,300개를 한 번씩 질의한 뒤 두 번 잰다
 *   (JTS PreparedGeometry는 첫 covers 때 내부 구조를 만든다)
 *
 *   java -cp geo-bench-jmh.jar com.fms.geo.bench.MemoryReport
 */
public final class MemoryReport {

    public static void main(String[] args) {
        System.out.println("[memory] " + VM.current().details().replace("\n", "\n[memory]   "));
        var points = BenchData.points();
        for (String dataset : List.of("seoul", "korea")) {
            List<Geofence> input = BenchData.geofences(dataset);
            GraphLayout in = GraphLayout.parseInstance(input);
            System.out.printf("[memory] %s 입력 List<Geofence> %d개: %,d 바이트, 객체 %,d%n", dataset, input.size(), in.totalSize(), in.totalCount());
            // 전국 bruteforce는 질의 벤치마크 대상이 아니지만 크기 비교용으로 같이 잰다
            for (String impl : List.of("bruteforce", "strtree", "h3-10", "h3-11", "h3-12")) {
                // 구현마다 새로 읽는다: 앞 구현의 질의가 입력 도형에 남긴 캐시가 다음 측정에 섞이지 않게
                input = BenchData.geofences(dataset);
                GeofenceIndex index = Targets.build(impl, input, null, null);
                print(dataset, impl, "만든 직후", index, input);
                for (var p : points) {
                    index.containing(p.lat(), p.lon());
                }
                print(dataset, impl, "질의 뒤", index, input); // 입력 도형도 envelope 등을 늦게 만들므로 다시 잰다
            }
        }
    }

    private static void print(String dataset, String impl, String when, GeofenceIndex index, List<Geofence> input) {
                GraphLayout in = GraphLayout.parseInstance(input);
                GraphLayout g = GraphLayout.parseInstance(index);
                GraphLayout both = GraphLayout.parseInstance(index, input);
                long ownSize = both.totalSize() - in.totalSize();
                long ownCount = both.totalCount() - in.totalCount();
                String extra = "";
                if (index instanceof H3GeofenceIndex h3) {
                    extra = String.format(", cellCount %,d, maxCandidatesPerCell %d", h3.cellCount(), h3.maxCandidatesPerCell());
                }
                System.out.printf("[memory] %s-%s %s: 인덱스 %,d 바이트(객체 %,d), 인덱스 - 입력 %,d 바이트(객체 %,d)%s%n",
                        dataset, impl, when, g.totalSize(), g.totalCount(), ownSize, ownCount, extra);
    }
}
