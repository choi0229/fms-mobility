package com.fms.geo;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * bench/geo/queries.sh가 만든 질의 점과 PostGIS 정답 CSV를 읽는다 (data/geo, git 제외).
 *
 *   queries.csv       id,lon,lat,kind
 *   answers-4326.csv  id,lot_ids   (덮는 주차장 id를 ';'로 이음, 없으면 빈칸)
 *
 * 좌표 문자열은 왕복 가능한 가장 짧은 표기라 Double.parseDouble로 PostGIS의 double과 같은 값이 된다.
 * 큰따옴표가 들어가는 열이 없어서 쉼표로만 나눈다(따옴표가 보이면 거부).
 */
public final class GeoQueries {

    public record QueryPoint(String id, double lon, double lat, String kind) {
    }

    private GeoQueries() {
    }

    public static List<QueryPoint> readPoints(Path path) throws IOException {
        List<QueryPoint> points = new ArrayList<>();
        for (String[] row : rows(path, "id,lon,lat,kind", 4)) {
            points.add(new QueryPoint(row[0], Double.parseDouble(row[1]), Double.parseDouble(row[2]), row[3]));
        }
        return List.copyOf(points);
    }

    /** 질의 점 id → 덮는 주차장 id 목록(파일에 적힌 순서 그대로). 빈칸이면 빈 리스트 */
    public static Map<String, List<String>> readAnswers(Path path) throws IOException {
        Map<String, List<String>> answers = new LinkedHashMap<>();
        for (String[] row : rows(path, "id,lot_ids", 2)) {
            List<String> lots = row[1].isEmpty() ? List.of() : List.of(row[1].split(";"));
            if (answers.put(row[0], lots) != null) {
                throw new IllegalArgumentException(path + ": id 중복 " + row[0]);
            }
        }
        return answers;
    }

    private static List<String[]> rows(Path path, String header, int columns) throws IOException {
        try (BufferedReader reader = Files.newBufferedReader(path)) {
            String first = reader.readLine();
            if (!header.equals(first)) {
                throw new IllegalArgumentException(path + ": 머리줄이 " + header + "가 아니다: " + first);
            }
            List<String[]> rows = new ArrayList<>();
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.indexOf('"') >= 0) {
                    throw new IllegalArgumentException(path + ": 따옴표가 있는 줄은 읽지 않는다: " + line);
                }
                String[] row = line.split(",", -1);
                if (row.length != columns) {
                    throw new IllegalArgumentException(path + ": 열이 " + columns + "개가 아니다: " + Arrays.toString(row));
                }
                rows.add(row);
            }
            return rows;
        }
    }
}
