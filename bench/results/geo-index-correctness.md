# 4단계 공간 인덱스 정확도: BruteForce·STRtree·H3와 PostGIS 정답

`GeofenceIndex` 구현체(BruteForce, STRtree, H3, PostGIS)를 질의 점 94,300개에 돌려, 점마다 결과를 PostGIS 정답(`answers-4326.csv`, `ST_Covers`)과 비교했다.
H3는 셀 고르는 기준 두 가지(CENTER, OVERLAPPING)와 해상도 10·11·12를 비교했다.
STRtree는 한 군데씩 일부러 깨뜨려 어떤 테스트가 잡는지 봤다. 관찰만 적는다.
주차장·질의 점·정답은 [geo-data.md](geo-data.md), [geo-queries.md](geo-queries.md)와 같다.

## 조건

- 코드
  - BruteForce·STRtree·H3 (1~4절): 브랜치 `feat/geo-h3-index`, HEAD `e46ea54` (feat(geo): H3 공간 인덱스 (h3-java 4.6.0)). 실험 전 작업 트리에 변경 없음
  - PostGIS (1절 PostGIS 행, 5절): 브랜치 `feat/geo-postgis-index`, HEAD `c82c17a` (feat(geo): PostGIS + GiST 공간 인덱스). 실행 전 작업 트리에 변경 없음
- 입력 (`data/geo/`, git 제외)

  | 파일                    | 내용                     | sha256                                                             |
  | ----------------------- | ------------------------ | ------------------------------------------------------------------ |
  | `seoul-parking.geojson` | 서울 주차장 면 4,554개   | `a4189f1088c9e569fe3fa22532d4fdbc66a2f6075bab643b317af40db9f855e7` |
  | `queries.csv`           | 질의 점 94,300개 (+헤더) | `0142e948ccc92c59137ed7c8e78f92629d512ffefe0d919fb8a10ee4f081c0e9` |
  | `answers-4326.csv`      | 정답 94,300행 (+헤더)    | `b9f2375675411beb22656c6f505c322584c1bab02b832bc17bf4730aed76b8ce` |

- 질의 점 kind별 개수: uniform 50,000, inside 20,000, near 20,000, vertex 2,000, edge 2,000, overlap 300
- 라이브러리 (`./gradlew :common:dependencies --configuration runtimeClasspath`)
  - JTS: `org.locationtech.jts:jts-core:1.20.0`
  - h3-java: `com.uber:h3:4.6.0`. jar 안의 `darwin-arm64/libh3-java.dylib`을 쓴다
- Java·빌드
  - Java: OpenJDK 21.0.12.1 (Temurin-21.0.12.1+1)
  - Gradle: 8.14.3
  - OS: Mac OS X 26.4.1 aarch64
  - JUnit 5.12.2, AssertJ 3.27.6
- 구현체 공통
  - 판정: `covers`
  - 좌표: 4326, `PrecisionModel.FLOATING`
  - 결과: id String 순
- H3 구현([H3GeofenceIndex.java](../../common/src/main/java/com/fms/common/geo/H3GeofenceIndex.java))
  - 만들 때: 주차장 조각(Polygon)마다 `polygonToCellsExperimental(외곽, 구멍들, res, flags)`를 부르고, 셀 집합을 합친다. 셀마다 그 셀을 받은 주차장 목록을 둔다
    - OVERLAPPING = `containment_overlapping`
    - CENTER = `containment_center`
  - 질의할 때: `latLngToCell(lat, lon, res)`로 셀을 하나 찾고, 그 셀의 후보마다 `PreparedGeometry.covers`로 판정한다
- PostGIS 구현([PostgisGeofenceIndex.java](../../geo-bench/src/main/java/com/fms/geo/PostgisGeofenceIndex.java))
  - 만들 때 `load(dataSource, table, geofences)`가 다음 순서로 한다
    1. 테이블을 지우고 다시 만든다: `id text PRIMARY KEY, geom geometry(Geometry, 4326)`
    2. JTS `WKBWriter(2)`로 만든 WKB를 `ST_GeomFromWKB(?, 4326)`로 batch INSERT 한다
    3. `CREATE INDEX … USING GIST (geom)`, `ANALYZE`
  - 테스트 테이블: 정답 대조는 `geo_test.answer`, 계약 테스트는 `geo_test.contract`
  - 질의: `SELECT id::text FROM <table> WHERE ST_Covers(geom, ST_SetSRID(ST_MakePoint(?, ?), 4326))`. 매개변수는 (경도, 위도)
  - 정렬: SQL `ORDER BY` 없이 Java에서 `result.sort(null)` (String 순), `List.copyOf`
- PostGIS 테스트 접속 ([PostgisTestDb.java](../../geo-bench/src/test/java/com/fms/geo/PostgisTestDb.java))
  - HikariCP 5.1.0, `maximumPoolSize` 4, `connectionTimeout` 2,000ms
  - JDBC: `jdbc:postgresql://localhost:5440/fms`, pgJDBC 42.7.4
  - DB: docker compose `fms-postgres` (`postgis/postgis:16-3.4`, amd64 이미지를 arm64 호스트에서 실행). 컨테이너 5432 → 호스트 5440
  - `PostgreSQL 16.4 (Debian 16.4-1.pgdg110+2) on x86_64-pc-linux-gnu`
  - `POSTGIS="3.4.3 e365945" GEOS="3.9.0-CAPI-1.16.2" PROJ="7.2.1"`
  - 연결이 안 되면 두 테스트 클래스는 `assumeTrue`로 건너뛴다. 이번 실행에서는 연결됐고 건너뛴 테스트는 0개
- 명령
  - 테스트: `./gradlew :common:test :geo-bench:test --rerun-tasks`
    - 정답 대조: `BruteForceAnswerTest`, `StrTreeAnswerTest`, `H3AnswerTest`
    - 계약: `*GeofenceIndexTest`
    - `H3AnswerTest`·`H3GeofenceIndexTest`는 res 11 OVERLAPPING만 쓴다
  - PostGIS 테스트: `./gradlew :geo-bench:test --tests "*PostgisGeofenceIndexTest" --tests "*PostgisAnswerTest" --rerun-tasks`
  - GiST 실행 계획(5절): `docker exec -i fms-postgres psql -U root -d fms -P pager=off -X`에 SQL을 넣었다
  - 깨 보기(실험마다):
    - `./gradlew :geo-bench:test --tests "*StrTreeAnswerTest" --rerun-tasks`
    - `./gradlew :common:test --tests "*StrTreeGeofenceIndexTest" --rerun-tasks`
  - 일회용 비교 프로그램(`/tmp`, 끝난 뒤 지움):
    - 프로젝트의 컴파일된 클래스를 그대로 쓴다(`GeoJsonGeofenceLoader`, `GeoQueries`, 각 구현체)
    - 비교는 `GeofenceAnswerTest`와 같다: 점마다 정답 id 집합 = 결과 id 집합
    - kind마다 끝까지 세서 "정답에만 / 결과에만 있는 id" 수를 낸다. 수는 (질의 점, 주차장 id) 쌍 기준
    - res 10·12와 CENTER 수치는 테스트에 없어 이 프로그램으로만 구했다
- H3 셀 통계
  - `cellCount()`, `maxCandidatesPerCell()`: 구현체의 메서드 값
  - 주차장당 셀 수: 비교 프로그램이 같은 호출(조각마다 `polygonToCellsExperimental`, 셀 집합 합)로 다시 셌다
    - 다시 센 셀 합집합 크기, 셀당 최대 주차장 수는 모든 설정에서 구현체 값과 같았다
- 백분위: 선형 보간 (PostgreSQL `percentile_cont`와 같은 방식)
- 면적 (3절)
  - Docker 데몬이 꺼져 있어 PostGIS `area_m2`(5179)를 쓰지 않았다
  - 대신 주차장마다 무게중심 기준 국소 등거리 평면(경도 × cos(위도), R = 6,371,008.8m)에서 JTS `getArea()`로 쟀다
  - 같은 방법으로 잰 서울 4,554개 면적: p50 340.7, p99 9,703.0, 최대 60,708.0, 최소 2.31m²
    - geo-data.md의 5179 값: p50 340.6, p99 9,700.5, 최대 60,695.5, 최소 2.31m²
- 시간: 테스트 로그(`[geo-answers]` 줄)와 비교 프로그램이 찍은 값. **참고용, 벤치마크 아님**

## 결과

### 1. 구현별 정답 대조

kind별 일치 수 / 전체 (점 기준, 정답 집합 = 결과 집합)

| 구현                  | uniform         | inside          | near            | vertex        | overlap   | edge          | edge 일치율 |
| --------------------- | --------------- | --------------- | --------------- | ------------- | --------- | ------------- | ----------- |
| BruteForce            | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 | 100.0%      |
| STRtree               | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 | 100.0%      |
| H3 res 10 OVERLAPPING | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 | 100.0%      |
| H3 res 11 OVERLAPPING | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 | 100.0%      |
| H3 res 12 OVERLAPPING | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 | 100.0%      |
| PostGIS + GiST        | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 | 100.0%      |

- BruteForce·STRtree·H3 5개 행은 비교 프로그램으로 셌다. "정답에만 있는 id", "결과에만 있는 id", String 순이 아닌 결과가 모두 0이다
- PostGIS 행은 `PostgisAnswerTest` 로그 값이다(비교 프로그램으로는 돌리지 않았다)
  - edge: 정답과 다른 주차장 {정답에만 0, 결과에만 0}, 경계까지 최대 0.00m
  - `결과는_id_String_순이고_중복이_없다` 통과
- 테스트로 확인한 것
  - BruteForce·STRtree·H3 res 11: `*AnswerTest` 8개씩 모두 통과
  - 계약 테스트: BruteForce·STRtree·H3 res 11에서 12개씩 모두 통과
  - 전체 결과: common·geo-bench 110개, 실패 0 (`feat/geo-h3-index`)
  - PostGIS: `PostgisAnswerTest` 8 / 8 통과, 계약 테스트 `PostgisGeofenceIndexTest` 12 / 12 통과, 건너뜀 0 (2회 실행 모두)
- res 10·12 대조는 비교 프로그램으로만 했다

H3 OVERLAPPING 셀 통계

| res | cellCount | maxCandidatesPerCell | 셀-주차장 쌍 | 주차장당 셀 수 p50 | p99 | 최대 | 최소 |
| --- | --------- | -------------------- | ------------ | ------------------ | --- | ---- | ---- |
| 10  | 5,225     | 18                   | 8,188        | 2                  | 5   | 15   | 1    |
| 11  | 13,643    | 12                   | 16,107       | 3                  | 16  | 59   | 1    |
| 12  | 46,718    | 6                    | 49,006       | 7                  | 68  | 341  | 1    |

- 셀-주차장 쌍 = 주차장마다 받은 셀 수의 합

만들기·질의 시간 (ms, 질의 = 94,300점 전체. **참고용, 벤치마크 아님**)

| 구현                  | 테스트 로그 1회차 (만들기 / 질의) | 테스트 로그 2회차 | 비교 프로그램 |
| --------------------- | --------------------------------- | ----------------- | ------------- |
| BruteForce            | 1 / 1,622                         | 2 / 1,642         | 1 / 1,516     |
| STRtree               | 6 / 99                            | 8 / 58            | 9 / 75        |
| H3 res 10 OVERLAPPING | –                                 | –                 | 764 / 57      |
| H3 res 11 OVERLAPPING | 899 / 60                          | 959 / 49          | 738 / 42      |
| H3 res 12 OVERLAPPING | –                                 | –                 | 973 / 46      |
| PostGIS + GiST        | 243 / 10,540                      | 233 / 10,903      | –             |

- 1회차: 실험 전, 2회차: 깨 보기 실험 4개와 복원이 끝난 뒤. 둘 다 위 테스트 명령으로 돌렸다
- PostGIS 1회차: 5절 실행 계획을 보기 전, 2회차: 5절이 끝나고 GiST를 복원한 뒤. 둘 다 PostGIS 테스트 명령으로 돌렸다
  - 만들기 = `load()` 전체(테이블 생성, 4,554행 INSERT, GiST, ANALYZE)
  - 질의 = 94,300점을 한 점씩 `containing` 호출(점마다 풀에서 연결을 받아 PreparedStatement 실행)
- 비교 프로그램은 한 JVM에서 위 표 순서대로, 이어서 CENTER 10·11·12를 한 번씩 돌렸다
- 테스트 로그에 res 10·12는 없다(`H3AnswerTest`는 res 11만)

### 2. H3 CENTER와 OVERLAPPING (비교 프로그램)

kind별 일치 수 / 전체

| res | 기준        | uniform         | inside          | near            | vertex        | overlap   | edge          |
| --- | ----------- | --------------- | --------------- | --------------- | ------------- | --------- | ------------- |
| 10  | CENTER      | 49,734 / 50,000 | 1,491 / 20,000  | 10,820 / 20,000 | 131 / 2,000   | 88 / 300  | 1,021 / 2,000 |
| 10  | OVERLAPPING | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 |
| 11  | CENTER      | 49,849 / 50,000 | 5,075 / 20,000  | 12,358 / 20,000 | 293 / 2,000   | 131 / 300 | 1,172 / 2,000 |
| 11  | OVERLAPPING | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 |
| 12  | CENTER      | 49,930 / 50,000 | 11,076 / 20,000 | 14,807 / 20,000 | 512 / 2,000   | 140 / 300 | 1,335 / 2,000 |
| 12  | OVERLAPPING | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 |

CENTER의 "정답에만 있는 id" 수 (결과에만 있는 id는 모든 res·kind에서 0)

| res | uniform | inside | near  | vertex | overlap | edge | 합     |
| --- | ------- | ------ | ----- | ------ | ------- | ---- | ------ |
| 10  | 268     | 18,528 | 9,183 | 1,882  | 404     | 980  | 31,245 |
| 11  | 151     | 14,928 | 7,642 | 1,717  | 235     | 828  | 25,501 |
| 12  | 70      | 8,930  | 5,198 | 1,494  | 207     | 665  | 16,564 |

- OVERLAPPING은 모든 res·kind에서 정답에만 / 결과에만 있는 id가 0이다

CENTER에서 셀이 0개인 주차장 (서울 4,554개 중)

| res | 셀 0개 주차장 | 비율  | 그 면적 p50 m² | 최대 m² | 최소 m² |
| --- | ------------- | ----- | -------------- | ------- | ------- |
| 10  | 4,150         | 91.1% | 291.6          | 9,989.3 | 2.31    |
| 11  | 2,902         | 63.7% | 187.5          | 2,534.0 | 2.31    |
| 12  | 1,010         | 22.2% | 92.3           | 684.9   | 2.31    |

CENTER 셀 통계

| res | cellCount | maxCandidatesPerCell | 셀-주차장 쌍 | 주차장당 셀 수 p50 | p99  | 최대 |
| --- | --------- | -------------------- | ------------ | ------------------ | ---- | ---- |
| 10  | 445       | 2                    | 450          | 0                  | 1    | 7    |
| 11  | 3,071     | 2                    | 3,092        | 0                  | 7    | 45   |
| 12  | 21,647    | 2                    | 21,768       | 2                  | 47.5 | 288  |

CENTER에서 틀린 예

| res | 질의 점 | kind    | lon, lat                               | 정답           | 결과    |
| --- | ------- | ------- | -------------------------------------- | -------------- | ------- |
| 10  | 50002   | inside  | 126.85232091436531, 37.50394877970413  | [619]          | []      |
| 11  | 94001   | overlap | 126.80715968248947, 37.557602503524315 | [724, 25488]   | [724]   |
| 11  | 90002   | vertex  | 127.0032026, 37.503729                 | [25947, 25948] | [25947] |
| 12  | 94041   | overlap | 126.83101001278284, 37.54064374942091  | [5256, 5272]   | [5256]  |

### 3. STRtree 일부러 깨 보기

- 대상: [StrTreeGeofenceIndex.java](../../common/src/main/java/com/fms/common/geo/StrTreeGeofenceIndex.java), 원본 sha256 `8b51e247e76e0a733e183de6807c4a96dec5cdb0d1e15ee6e281590124718c81`
- 원본을 `/tmp`에 백업해 두고 실험마다 다음 순서로 했다:
  1. 한 군데만 바꾼다
  2. 위 두 테스트 명령을 돌린다
  3. 비교 프로그램을 돌린다
  4. 계약 테스트 두 버전을 돌린다
  5. 백업으로 되돌리고 sha256을 확인한다
- 계약 테스트 보강 전후 비교
  - 보강 전: `edf5bca`의 `GeofenceIndexContractTest` (10개)
  - 보강 후: `da43889` 이후, 현재 파일 (12개)
  - 두 버전을 일회용 러너(`/tmp`)로 같은 구현에 돌렸다. 러너는 `@Test` 메서드를 리플렉션으로 하나씩 부르고 예외를 실패로 센다
  - 원본 STRtree에서 두 버전 모두 실패 0이다
  - 각 실험에서 보강 후 러너의 실패 목록은 Gradle `StrTreeGeofenceIndexTest`의 실패 목록과 같았다
- 보강 내용 (`da43889`)
  - `겹친_주차장은_모두_id_순으로_돌려준다`를 바꿨다: 넣는 순서 e, d, c, b, a, 위치 순서 c, a, e, b, d
  - 추가: `bbox_안이어도_45도_기운_사각형_밖이면_덮지_않는다`
  - 추가: `bbox_안이어도_L자의_빈_곳이면_덮지_않는다`

바꾼 줄

| 실험 | 전                                                                      | 후                                                             |
| ---- | ----------------------------------------------------------------------- | -------------------------------------------------------------- |
| 1    | `if (entry.geometry().covers(point)) { result.add(entry.id()); }` (3줄) | `result.add(entry.id());`                                      |
| 2    | `if (entry.geometry().covers(point)) {`                                 | `if (entry.geometry().contains(point)) {`                      |
| 3    | `Point point = FACTORY.createPoint(new Coordinate(lon, lat));`          | `Point point = FACTORY.createPoint(new Coordinate(lat, lon));` |
| 4    | `result.sort(null);`                                                    | (줄 삭제)                                                      |

kind별 일치 수 / 전체

| 실험 | uniform         | inside          | near            | vertex        | overlap   | edge                   |
| ---- | --------------- | --------------- | --------------- | ------------- | --------- | ---------------------- |
| 1    | 49,577 / 50,000 | 19,126 / 20,000 | 13,990 / 20,000 | 1,934 / 2,000 | 299 / 300 | 1,000 / 2,000 (50.0%)  |
| 2    | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 0 / 2,000     | 300 / 300 | 1,981 / 2,000 (99.1%)  |
| 3    | 49,635 / 50,000 | 0 / 20,000      | 10,144 / 20,000 | 0 / 2,000     | 0 / 300   | 960 / 2,000 (48.0%)    |
| 4    | 50,000 / 50,000 | 20,000 / 20,000 | 20,000 / 20,000 | 2,000 / 2,000 | 300 / 300 | 2,000 / 2,000 (100.0%) |

정답에만 / 결과에만 있는 id 수

| 실험 | uniform | inside     | near      | vertex    | overlap | edge      | 합         |
| ---- | ------- | ---------- | --------- | --------- | ------- | --------- | ---------- |
| 1    | 0 / 453 | 0 / 936    | 0 / 6,384 | 0 / 71    | 0 / 1   | 0 / 1,042 | 0 / 8,887  |
| 2    | 0 / 0   | 0 / 0      | 0 / 0     | 2,013 / 0 | 0 / 0   | 20 / 0    | 2,033 / 0  |
| 3    | 370 / 0 | 20,055 / 0 | 9,877 / 0 | 2,019 / 0 | 600 / 0 | 1,042 / 0 | 33,963 / 0 |
| 4    | 0 / 0   | 0 / 0      | 0 / 0     | 0 / 0     | 0 / 0   | 0 / 0     | 0 / 0      |

- edge에서 정답과 다른 주차장의 경계까지 최대 거리(테스트 로그): 실험 1 127m, 실험 2 5.41e-10m, 실험 3 6.42m, 실험 4 0m
- 실험 4에서 String 순이 아닌 결과: uniform 3, inside 27, near 15, vertex 9, overlap 140, edge 1 (합 195). 실험 1~3은 0

실패한 테스트

| 실험 | StrTreeAnswerTest (8개 중)                                                                          | StrTreeGeofenceIndexTest 계약 (12개 중)                                                                                                                                                                                                                                                                                          |
| ---- | --------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | 6: uniform, inside, near, vertex, overlap, `edge는_일치율을_기록하고_다른_점은_경계까지_1mm_이하다` | 3: `bbox_안이어도_45도_기운_사각형_밖이면_덮지_않는다`, `bbox_안이어도_L자의_빈_곳이면_덮지_않는다`, `구멍_안은_덮지_않고_구멍_경계는_덮는다`                                                                                                                                                                                    |
| 2    | 1: vertex                                                                                           | 5: `꼭짓점_위의_점을_덮는다`, `변_위의_점을_덮는다`, `구멍_안은_덮지_않고_구멍_경계는_덮는다`, `MultiPolygon의_조각이_만나는_꼭짓점에서도_id는_한_번`, `bbox_안이어도_L자의_빈_곳이면_덮지_않는다`                                                                                                                               |
| 3    | 6: uniform, inside, near, vertex, overlap, edge                                                     | 8: `꼭짓점_위의_점을_덮는다`, `변_위의_점을_덮는다`, `구멍_안은_덮지_않고_구멍_경계는_덮는다`, `MultiPolygon의_조각이_만나는_꼭짓점에서도_id는_한_번`, `겹친_주차장은_모두_id_순으로_돌려준다`, `id_순서는_String_자연_순서다`, `bbox_안이어도_45도_기운_사각형_밖이면_덮지_않는다`, `bbox_안이어도_L자의_빈_곳이면_덮지_않는다` |
| 4    | 1: `결과는_id_String_순이고_중복이_없다`                                                            | 2: `id_순서는_String_자연_순서다`, `겹친_주차장은_모두_id_순으로_돌려준다`                                                                                                                                                                                                                                                       |

- 실험 2의 edge 테스트는 20점이 정답과 달랐지만 통과했다(경계까지 1mm 이하)

계약 테스트 보강 전후, 각 실험에서 실패한 계약 테스트 수

| 실험                  | 보강 전 (10개 중) | 보강 후 (12개 중) | 보강 후에 새로 실패한 테스트                                                                     |
| --------------------- | ----------------- | ----------------- | ------------------------------------------------------------------------------------------------ |
| 1 (covers 제거)       | 1                 | 3                 | `bbox_안이어도_45도_기운_사각형_밖이면_덮지_않는다`, `bbox_안이어도_L자의_빈_곳이면_덮지_않는다` |
| 2 (covers → contains) | 4                 | 5                 | `bbox_안이어도_L자의_빈_곳이면_덮지_않는다`                                                      |
| 3 (lat, lon 뒤바꿈)   | 6                 | 8                 | `bbox_안이어도_45도_기운_사각형_밖이면_덮지_않는다`, `bbox_안이어도_L자의_빈_곳이면_덮지_않는다` |
| 4 (sort 제거)         | 1                 | 2                 | `겹친_주차장은_모두_id_순으로_돌려준다`                                                          |

- 보강 전에 실험 1을 잡은 테스트: `구멍_안은_덮지_않고_구멍_경계는_덮는다`
- 보강 전에 실험 4를 잡은 테스트: `id_순서는_String_자연_순서다`

틀린 예

| 실험 | 질의 점                                      | kind    | lon, lat                               | 정답            | 결과                  |
| ---- | -------------------------------------------- | ------- | -------------------------------------- | --------------- | --------------------- |
| 1    | 84                                           | uniform | 126.94378771176217, 37.53881674680911  | []              | [1097]                |
| 1    | 94115                                        | overlap | 127.00818387944241, 37.573489958905    | [13323, 13325]  | [13323, 13324, 13325] |
| 2    | 90002                                        | vertex  | 127.0032026, 37.503729                 | [25947, 25948]  | [25947]               |
| 2    | 92013                                        | edge    | 126.99875432112746, 37.568106          | [13436]         | []                    |
| 3    | 50002                                        | inside  | 126.85232091436531, 37.50394877970413  | [619]           | []                    |
| 3    | 94001                                        | overlap | 126.80715968248947, 37.557602503524315 | [724, 25488]    | []                    |
| 4    | 계약 `겹친_주차장은_모두_id_순으로_돌려준다` | –       | 테스트용 정사각형 5개                  | [a, b, c, d, e] | [c, a, e, b, d]       |
| 4    | 계약 `id_순서는_String_자연_순서다`          | –       | 테스트용 정사각형 2개                  | [10, 9]         | [9, 10]               |

### 4. 복원 확인

- 실험 1~4마다 백업으로 되돌린 뒤 `StrTreeGeofenceIndex.java` sha256이 원본 `8b51e247…8c81`과 같았다
- 마지막 복원 뒤 sha256: `8b51e247e76e0a733e183de6807c4a96dec5cdb0d1e15ee6e281590124718c81`
- 복원한 원본으로 `./gradlew :common:test :geo-bench:test --rerun-tasks`: 110개, 실패 0
- 이 문서를 쓴 뒤 `git status --short`: `?? bench/results/geo-index-correctness.md` 한 줄
- `/tmp`의 일회용 파일(백업, 비교 프로그램, 계약 러너, 로그)은 지웠다

### 5. GiST 실행 계획

조건

- 테이블: `geo.parking_lot` (전국 47,305행, `id integer`, 2,468 페이지, 19 MB). `geo_test.answer`(서울 4,554행)가 아니다
- GiST: `parking_lot_geom_gist` = `CREATE INDEX parking_lot_geom_gist ON geo.parking_lot USING gist (geom)` (238 페이지, 1,904 kB)
- 질의 점: 50002 (inside, lon 126.85232091436531, lat 37.50394877970413, 정답 [619])
  - `SELECT id::text …`를 그대로 실행한 결과도 `619` 한 행이다
- SQL: PostGIS 구현과 같은 꼴이고, 매개변수 대신 리터럴을 넣었다

  ```sql
  EXPLAIN (ANALYZE, BUFFERS)
  SELECT id::text FROM geo.parking_lot
  WHERE ST_Covers(geom, ST_SetSRID(ST_MakePoint(126.85232091436531, 37.50394877970413), 4326));
  ```

  - 계획에 상수로 나타난 점: `'0101000020E61000005539056D8CB65F401CD8C36481C04240'::geometry` (아래 표에서는 `점`)

- 설정 (실행 전 `current_setting`)
  - `jit` on, `jit_above_cost` 100,000, `jit_inline_above_cost` 500,000, `jit_optimize_above_cost` 500,000
  - `max_parallel_workers_per_gather` 2, `shared_buffers` 128MB
- 순서 (시각은 KST, 2026-12-30). 조건마다 `docker exec … psql` 세션을 하나씩 새로 열었다
  1. 15:39:43 GiST 있음: 한 세션에서 3회 연속
  2. 15:39:44 `DROP INDEX geo.parking_lot_geom_gist`. 뒤에 `pg_indexes`에는 `parking_lot_pkey`만 남았다
  3. 15:39:44 GiST 없음: 한 세션에서 3회 연속
  4. 15:39:44 GiST 없음, `SET jit = off` (`SHOW jit` → off): 새 세션에서 1회
  5. 15:39:45 `psql < bench/geo/gist.sql`로 복원 (`CREATE INDEX parking_lot_geom_gist …`, `ANALYZE geo.parking_lot`)
- 이 테이블의 `last_analyze`
  - 실행 전: 2026-12-30 05:06:43 UTC
  - 복원 뒤: 06:39:45 UTC (gist.sql의 ANALYZE)

계획 모양 (같은 조건의 회차끼리 같았다)

| 조건               | 계획 노드                                                                     | 비용 추정 (최상위)           | Index Cond  | Filter                | Rows Removed by Filter              |
| ------------------ | ----------------------------------------------------------------------------- | ---------------------------- | ----------- | --------------------- | ----------------------------------- |
| GiST 있음          | `Index Scan using parking_lot_geom_gist on parking_lot`                       | 0.28..20.80, rows=1          | `geom ~ 점` | `st_covers(geom, 점)` | (줄 없음)                           |
| GiST 없음          | `Gather` (Workers Planned 1, Launched 1) → `Parallel Seq Scan on parking_lot` | 1,000.00..351,577.25, rows=1 | –           | `st_covers(geom, 점)` | 23,652 (Parallel Seq Scan, loops=2) |
| GiST 없음, jit off | 위와 같다                                                                     | 1,000.00..351,577.25, rows=1 | –           | `st_covers(geom, 점)` | 23,652 (loops=2)                    |

- Parallel Seq Scan의 비용 추정: 0.00..350,577.15, rows=1
- 세 조건 모두 최상위 노드 actual rows=1

회차별 값 (ms)

| 조건               | 회  | Planning Time | Execution Time | 최상위 actual time | Parallel Seq Scan actual time | JIT  | JIT Generation / Inlining / Optimization / Emission / Total | 실행 Buffers    | 계획 Buffers   |
| ------------------ | --- | ------------- | -------------- | ------------------ | ----------------------------- | ---- | ----------------------------------------------------------- | --------------- | -------------- |
| GiST 있음          | 1   | 11.949        | 1.371          | 1.235..1.236       | –                             | 없음 | –                                                           | shared hit=27   | shared hit=148 |
| GiST 있음          | 2   | 0.068         | 0.031          | 0.025..0.025       | –                             | 없음 | –                                                           | shared hit=3    | (줄 없음)      |
| GiST 있음          | 3   | 0.063         | 0.031          | 0.026..0.026       | –                             | 없음 | –                                                           | shared hit=3    | (줄 없음)      |
| GiST 없음          | 1   | 18.198        | 297.040        | 110.862..215.239   | 105.864..110.555              | 사용 | 11.064 / 0.000 / 20.024 / 189.729 / 220.817                 | shared hit=2468 | shared hit=156 |
| GiST 없음          | 2   | 0.103         | 108.874        | 2.472..108.653     | 1.248..3.861                  | 사용 | 5.381 / 0.000 / 0.147 / 2.031 / 7.559                       | shared hit=2468 | (줄 없음)      |
| GiST 없음          | 3   | 0.114         | 109.254        | 2.243..109.007     | 1.133..3.731                  | 사용 | 5.496 / 0.000 / 0.150 / 1.790 / 7.437                       | shared hit=2468 | (줄 없음)      |
| GiST 없음, jit off | 1   | 17.821        | 28.852         | 2.753..28.049      | 0.578..3.612                  | 끔   | –                                                           | shared hit=2468 | shared hit=154 |

- "JIT 없음"은 계획 출력에 `JIT:` 부분이 없다는 뜻이다
- JIT를 쓴 3회는 모두 `Functions: 8`, `Options: Inlining false, Optimization false, Expressions true, Deforming true`
- 7회 모두 `shared read`가 출력에 없다 (읽기는 모두 shared hit)
- "계획 Buffers (줄 없음)": 그 회차 출력에 `Planning:` / `Buffers:` 줄이 없다
- 실행 Buffers의 shared hit=2468은 `geo.parking_lot`의 페이지 수(2,468)와 같다

끝난 뒤 확인

- `pg_indexes` (schema geo, table parking_lot): `parking_lot_geom_gist` (`CREATE INDEX parking_lot_geom_gist ON geo.parking_lot USING gist (geom)`), `parking_lot_pkey`
  - 실행 전 목록과 같다
- GiST 크기: 1,904 kB (실행 전과 같다)
- 복원 뒤 PostGIS 테스트 2회차: `PostgisAnswerTest` 8 / 8, `PostgisGeofenceIndexTest` 12 / 12 통과
- `src/main` 변경 없음. 이 문서를 고친 뒤 `git status --short`: ` M bench/results/geo-index-correctness.md` 한 줄
- `/tmp`의 일회용 파일(테스트 로그, 실행 계획 출력)은 지웠다

## 해석

### 1. 인덱스는 "후보를 얼마나 줄이나"만 다르고, 판정은 하나다

BruteForce, STRtree, H3 res 10·11·12가 94,300점 모두 PostGIS 정답과 같았다(관찰 1). 다섯 구현은 모두 마지막에 같은 `covers`로 판정하고, 후보를 고르는 방식만 다르다. 그래서 정확도를 결정하는 건 후보 단계가 정답 주차장을 빠뜨리지 않느냐 하나뿐이다. edge까지 100%인 것은 JTS와 PostGIS(GEOS)가 경계 근처에서 같은 판정 알고리즘을 쓰기 때문으로 본다. 정답이 애매한 점에서도 둘은 같은 답을 낸다.

### 2. 후보 단계는 놓침을, 판정 단계는 오탐을 책임진다

H3 CENTER는 모든 해상도에서 "정답에만 있는 id"만 생기고 "결과에만 있는 id"는 0이었다(관찰 2). 반대로 STRtree에서 판정을 뺀 실험 1은 "결과에만 있는 id"만 8,887개 생겼다(관찰 3). 두 단계가 서로 다른 종류의 오류를 막는다. 후보를 넓게 잡는 건 비용만 늘리지만, 좁게 잡으면 조용히 놓친다. 그래서 후보 단계는 넉넉하게 잡는 쪽이 맞다.

### 3. 셀 중심 기준은 이 데이터에서 어느 해상도에서도 쓸 수 없다

CENTER에서 셀이 하나도 없는 주차장은 res 10에서 91%, res 11에서 64%였고, 가장 촘촘한 res 12에서도 22%였다(관찰 2). 서울 주차장 면적 중앙값(341㎡)이 res 11 셀(2,150㎡)보다 작고 res 12 셀(307㎡)과 비슷하기 때문이다. 해상도를 올려도 놓침이 줄 뿐 0이 되지 않으므로, 해상도가 아니라 셀 고르는 기준을 바꿔야 했다. OVERLAPPING은 모든 해상도에서 놓침이 0이었다.

### 4. 균일 점만 있었다면 이 버그는 보이지 않았다

CENTER의 uniform 일치는 res 10에서도 99.5%였다(관찰 2). 균일 점 대부분은 원래 어느 주차장에도 속하지 않아서, 후보를 놓쳐도 답이 같다. 차량 GPS도 대부분 도로 위라 같은 성질을 가진다. 주차장 안(inside 7.5%), 경계(vertex 6.6%), 겹침(overlap 29%) 점에서만 차이가 크게 드러났다. 질의 점을 kind별로 나눠 만든 것이 이 차이를 보이게 했다.

### 5. 해상도는 "셀 수"와 "셀당 후보 수"를 맞바꾼다

res 10 → 12로 가면 셀 수는 5,225 → 46,718로 약 9배가 되고, 셀당 최대 후보는 18 → 6으로 준다(관찰 1). 주차장당 셀 수의 최대는 15 → 341로, 큰 주차장 몇 개가 셀 수를 끌어올린다. 정확도는 셋이 같으므로, 해상도는 메모리와 질의 속도로 고른다. 그 비교는 JMH에서 한다. 이 문서의 시간은 JIT 워밍업 전 값이라 비교에 쓰지 않는다.

### 6. 테스트가 초록이어도 구조 때문에 우연히 통과할 수 있다

처음 계약 테스트는 실험 1(판정 제거)을 1개, 실험 4(정렬 제거)를 1개로만 잡았다(관찰 3). fixture가 축에 나란한 정사각형이라 bbox와 폴리곤이 같았고, STRtree가 결과를 위치 순서로 돌려주는데 그 순서가 우연히 id 순서와 같았기 때문이다. 기운 사각형·L자 도형과 위치 순서가 id 순서와 다른 배치를 넣자 각각 3개, 2개로 늘었다. 테스트를 만든 뒤 구현을 일부러 깨 보지 않았다면 이 빈틈은 남아 있었을 것이다.

### 7. 위도·경도가 뒤바뀌면 오류 없이 빈 결과가 나온다

실험 3에서는 결과에만 있는 id가 0이었다(관찰 3). 즉 틀린 답이 아니라 답이 아예 나오지 않는다. 서울 좌표를 뒤집으면 주차장이 없는 곳이 되기 때문이다. 운영에서는 예외도 로그도 없이 주차 이벤트가 사라지는 형태로 나타난다. 정답 대조 테스트가 이를 잡고, 수신 단계의 좌표 범위 검사로 더 일찍 막을 수 있다.

### 8. PostGIS도 같은 두 단계로 판정한다

GiST가 있을 때 계획은 `Index Cond: geom ~ 점`으로 bbox 후보를 거르고 `Filter: st_covers`로 정밀 판정했다(관찰 5). STRtree·H3의 "후보 → covers" 구조와 같고, 정답 대조도 94,300점 모두 같았다(관찰 1). 차이는 후보를 고르는 자료구조가 DB 안에 있다는 것뿐이다. GiST가 없으면 전국 47,305행, 2,468페이지를 모두 읽어 판정했다. 같은 세션의 2·3회차 기준으로 0.031ms와 109ms, JIT를 끄면 28.9ms다.

### 9. 짧은 질의에서는 JIT가 오히려 느리게 만들었다

GiST가 없을 때 비용 추정이 351,577로 `jit_above_cost`(100,000)를 넘어 JIT가 켜졌다. 첫 회에는 JIT에만 221ms를 썼다(관찰 5). 같은 조건에서 JIT를 끄자 28.9ms로, JIT를 켠 2·3회차(약 109ms)보다 빨랐다. 2·3회차의 JIT 시간은 7.5ms뿐이라, 나머지 차이가 어디서 오는지는 이 측정으로 나누지 못했다. amd64 이미지를 arm64에서 에뮬레이션으로 돌리는 환경이라 JIT 코드 생성이 특히 불리했을 수 있다. 인덱스가 있으면 비용 추정이 20.8로 떨어져 JIT가 켜지지 않으므로, 이 서비스의 질의에서는 GiST가 JIT 문제도 같이 없앤다.

### 10. DB 안의 판정보다 DB까지 가는 길이 훨씬 비싸다

GiST를 쓴 판정은 DB 안에서 0.031ms였다(관찰 5). 그런데 테스트에서 Java가 잰 시간은 점 하나에 약 112µs였다(관찰 1, 10,540ms ÷ 94,300). 차이인 약 80µs는 풀에서 연결을 받고, 질의를 보내고, 결과를 받는 데 쓰였다. 메모리 안 STRtree는 판정까지 합쳐 약 0.6µs다. 세션마다 첫 질의의 Planning Time이 12~18ms인 것도 같은 성질이다. 연결을 재사용하고 PreparedStatement를 쓰는 것이 전제다. 어느 구현을 v3에 붙일지는 같은 조건의 벤치마크로 정한다.
