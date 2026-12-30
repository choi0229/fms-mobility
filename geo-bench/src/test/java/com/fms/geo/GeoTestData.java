package com.fms.geo;

import org.junit.jupiter.api.Assumptions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

/**
 * data/geo 파일(git 제외)을 쓰는 테스트의 입력 위치. 파일이 없으면 이유를 표준 출력에 찍고 테스트를 건너뛴다(실패가 아니다).
 * 위치는 시스템 속성 geo.data.dir (geo-bench/build.gradle이 저장소의 data/geo로 넣는다).
 */
final class GeoTestData {

    static final String PARKING = "seoul-parking.geojson";
    static final String QUERIES = "queries.csv";
    static final String ANSWERS_4326 = "answers-4326.csv";

    private GeoTestData() {
    }

    static Path dir() {
        return Path.of(System.getProperty("geo.data.dir", "../data/geo"));
    }

    /** 파일이 다 있으면 경로를 돌려주고, 하나라도 없으면 건너뛴다 */
    static Path require(Class<?> testClass, String... names) {
        Path dir = dir();
        List<String> missing = Arrays.stream(names).filter(n -> !Files.isRegularFile(dir.resolve(n))).toList();
        if (!missing.isEmpty()) {
            String reason = "[geo-data] " + testClass.getSimpleName() + " 건너뜀: " + dir.toAbsolutePath() + "에 " + missing
                    + " 없음 (git 제외 파일. bench/geo/load.sh, bench/geo/queries.sh로 만든다)";
            System.out.println(reason);
            Assumptions.abort(reason);
        }
        return dir;
    }
}
