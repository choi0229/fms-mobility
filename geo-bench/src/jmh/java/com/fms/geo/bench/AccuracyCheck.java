package com.fms.geo.bench;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.geo.GeoQueries.QueryPoint;

import java.util.*;

/**
 * 측정 전 정확도 확인. 벤치마크와 같은 Targets.create()로 인덱스를 만들고 질의 점 94,300개 전부를 비교한다.
 * - seoul-*: answers-4326.csv (PostGIS ST_Covers)와 점마다 id 집합 비교
 * - korea-*: 전국 BruteForce 결과와 비교 (전국 BruteForce는 이 기준 생성용, 측정 대상 아님)
 * - 결과가 String 순·중복 없음인지도 센다
 * 하나라도 다르면 종료 코드 1.
 *
 *   java -cp geo-bench-jmh.jar com.fms.geo.bench.AccuracyCheck [target ...]
 */
public final class AccuracyCheck {

    private static final List<String> KINDS = List.of("uniform", "inside", "near", "vertex", "overlap", "edge");

    public static void main(String[] args) throws Exception {
        List<String> targets = args.length > 0 ? List.of(args) : Targets.QUERY_TARGETS;
        List<QueryPoint> points = BenchData.points();
        Map<String, List<String>> answers = BenchData.answers4326();

        Map<String, List<String>> korea = null;
        boolean allOk = true;
        for (String target : targets) {
            Map<String, List<String>> reference;
            if (Targets.dataset(target).equals("seoul")) {
                reference = answers;
            } else {
                if (korea == null) {
                    long t0 = System.nanoTime();
                    BruteForceGeofenceIndex bf = new BruteForceGeofenceIndex(BenchData.geofences("korea"));
                    korea = new HashMap<>();
                    for (QueryPoint p : points) {
                        korea.put(p.id(), bf.containing(p.lat(), p.lon()));
                    }
                    System.out.printf("[accuracy] 전국 BruteForce 기준 생성 %.1fs%n", (System.nanoTime() - t0) / 1e9);
                    int differ = 0;
                    for (QueryPoint p : points) {
                        if (!new HashSet<>(korea.get(p.id())).equals(new HashSet<>(answers.get(p.id())))) {
                            differ++;
                        }
                    }
                    System.out.printf("[accuracy] 전국 BruteForce 결과가 서울 정답(answers-4326)과 다른 점: %d / %d%n", differ, points.size());
                }
                reference = korea;
            }

            long t0 = System.nanoTime();
            Map<String, List<String>> results = new HashMap<>();
            try (Targets.Built built = Targets.create(target, 1)) {
                for (QueryPoint p : points) {
                    results.put(p.id(), built.index().containing(p.lat(), p.lon()));
                }
            }
            double sec = (System.nanoTime() - t0) / 1e9;

            StringBuilder line = new StringBuilder();
            boolean ok = true;
            for (String kind : KINDS) {
                int total = 0, same = 0, refOnly = 0, resultOnly = 0, unsorted = 0;
                for (QueryPoint p : points) {
                    if (!p.kind().equals(kind)) continue;
                    total++;
                    List<String> r = results.get(p.id());
                    if (!r.equals(r.stream().distinct().sorted().toList())) unsorted++;
                    Set<String> exp = new HashSet<>(reference.get(p.id()));
                    Set<String> act = new HashSet<>(r);
                    if (exp.equals(act)) {
                        same++;
                        continue;
                    }
                    for (String id : exp) if (!act.contains(id)) refOnly++;
                    for (String id : act) if (!exp.contains(id)) resultOnly++;
                }
                ok &= same == total && unsorted == 0;
                line.append(String.format(" %s %d/%d(기준에만 %d, 결과에만 %d, 순서 %d)", kind, same, total, refOnly, resultOnly, unsorted));
            }
            System.out.printf("[accuracy] %s 기준=%s %s%s (만들기+질의 %.1fs)%n", target,
                    reference == answers ? "answers-4326" : "korea-bruteforce", ok ? "일치" : "불일치", line, sec);
            allOk &= ok;
        }
        System.out.println("[accuracy] " + (allOk ? "전부 일치" : "불일치 있음"));
        System.exit(allOk ? 0 : 1);
    }
}
