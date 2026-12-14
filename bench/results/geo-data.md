# 4단계 공간 질의 준비: OSM 주차장 폴리곤 적재와 데이터 특성

OpenStreetMap의 amenity=parking 면과 서울 행정경계를 PostGIS 스키마 `geo`에 적재하고, 개수·도형·겹침을 센다. 관찰만 적는다.

> 지도 데이터 © OpenStreetMap contributors, [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/) 조건으로 이용 가능. 출처: https://www.openstreetmap.org/copyright
> 추출본: Geofabrik GmbH (https://download.geofabrik.de/asia/south-korea.html)

## 조건

- 원본: Geofabrik `south-korea-latest.osm.pbf`. 2026-12-13 14:0x(KST)에 받았고, `latest`가 가리킨 날짜 파일 `asia/south-korea/south-korea-261212.osm.pbf`를 그 이름으로 저장했다(`data/osm/`, `.gitignore`의 `data/`로 git 제외)
  - 서버 Last-Modified: 2026-12-13 00:20:44 GMT
  - 크기: 294,084,615 바이트
  - sha256: `14787bf4cb1450b0f53ba2a56e310a5f336a39068d64878c8239866a8a766a12`
  - md5: `fb5731677867791639f954ade7ed733e` (Geofabrik `.md5` 파일과 같다)
  - 첫 다운로드는 266,256,384 바이트에서 끊겼고(`curl: (18)`), `curl -C -`로 이어 받은 뒤 md5를 확인했다
- DB: docker compose `fms-postgres` (`postgis/postgis:16-3.4`, amd64 이미지를 arm64 호스트에서 실행)
  - PostgreSQL 16.4, `POSTGIS="3.4.3 e365945" GEOS="3.9.0-CAPI-1.16.2" PROJ="7.2.1"`
  - postgis 확장은 이미 public 스키마에 설치돼 있었다(postgis_topology·postgis_tiger_geocoder도 설치됨). docker-compose.yml은 바꾸지 않았다
- 도구: 로컬에 osm2pgsql·osmium·ogr2ogr·psql이 없다. GDAL 공식 이미지 `ghcr.io/osgeo/gdal:ubuntu-small-3.10.3`(GDAL 3.10.3, arm64, digest `sha256:dab45abc…5caa`)의 ogr2ogr·ogrinfo를 docker로 실행했다
  - OSM 드라이버 설정: [bench/geo/osmconf.ini](../geo/osmconf.ini) = GDAL 3.10.3 기본값에서 `[points]`·`[multipolygons]`의 `attributes`만 바꿨다(amenity·parking·access·admin_level·boundary를 열로)
  - 면 조립은 GDAL OSM 드라이버가 한다: 닫힌 way 중 `closed_ways_are_polygons` 키(amenity 포함)가 있는 것, `type=multipolygon`·`type=boundary` relation
  - psql은 `fms-postgres` 컨테이너 안의 것을 쓴다
- 명령: `bench/geo/load.sh` (적재), `docker exec -i fms-postgres psql -U root -d fms -P pager=off < bench/geo/stats.sql` (이 문서의 표)
- load.sh 순서:
  1. `DROP SCHEMA geo CASCADE` → `CREATE SCHEMA geo`
  2. ogr2ogr `multipolygons` 레이어 중 `amenity = 'parking' OR boundary = 'administrative'` → `geo.osm_area_raw` (`-lco SPATIAL_INDEX=NONE`)
  3. ogrinfo로 `points` 레이어의 `amenity = 'parking'` 개수만 세어 `geo.load_meta`에 기록 (적재 안 함)
  4. SQL: `geo.boundary`(서울특별시 admin_level 4, 그 안의 admin_level 6), `geo.parking_lot_validity`(원본 유효성), `geo.parking_lot`, 끝에 ANALYZE
  5. `data/geo/seoul-parking.geojson` 내보내기 (git 제외). ogr2ogr GeoJSON `-lco COORDINATE_PRECISION=15 -lco WRITE_NAME=NO` (파일의 `xy_coordinate_resolution`: 1e-15)
     - 처음에는 7이었다. 7에서 15로 바꾼 이유와 좌표 일치 검사는 [geo-queries.md](geo-queries.md) 1)
- `geo.parking_lot`
  - id: (osm_type way 먼저, osm_id) 순 번호
  - osm_type: relation id가 있으면 relation, 없으면 way
  - geom: `ST_Multi(ST_CollectionExtract(ST_MakeValid(원본), 3))`, 4326
  - geom_5179: geom을 EPSG:5179로 변환
  - area_m2: `ST_Area(geom_5179)`
  - vertex_count: `ST_NPoints(geom)` (고리마다 닫는 점 포함)
  - gu: `ST_PointOnSurface(geom)`을 담는 admin_level 6 경계의 이름
  - in_seoul: `ST_PointOnSurface(geom)`이 서울특별시 경계 안
- 인덱스: 기본 키(btree)만 있다. GiST 없음(`pg_indexes` 확인)
- 소요 시간(load.sh, 정밀도 7로 2회 / 15로 2회): 50s / 51s / 51s / 51s
  - multipolygons 19 / 18s
  - points 개수 3 / 4s
  - SQL 27 / 28s
  - GeoJSON 1 / 1s (15로 1 / 1s)
  - stats.sql: 약 21s
- 재실행: 정밀도 15로 2회 실행한 결과가 같았다
  - 같은 값: `geo.parking_lot`·`geo.boundary`·`geo.parking_lot_validity` 전체 행의 md5(정밀도 7일 때 2회와도 같다)
  - `seoul-parking.geojson`: 1,824,017 바이트, sha256 `a4189f1088c9e569fe3fa22532d4fdbc66a2f6075bab643b317af40db9f855e7`
  - 정밀도 7일 때 파일: 1,823,985 바이트, sha256 `949eeda6…0f58`
  - 다른 것: `pg_indexes` 목록 순서뿐
- ogr2ogr 경고: `Non closed ring detected` 8줄 (`data/geo/ogr2ogr-multipolygons.err`). 적재한 면과의 관계는 [geo-queries.md](geo-queries.md) 1)
- 행정경계 레벨 확인: PointOnSurface가 서울 경계 안인 administrative 면은 admin_level 4: 1, 6: 25, 8: 424, 10: 271, 11: 18, 값 없음 18이다. 자치구는 admin_level 6(25개)으로 적재했다

## 결과

### 1. 개수

| 항목                                       | 값     |
| ------------------------------------------ | ------ |
| amenity=parking 면 (전국)                  | 47,305 |
| ├ 닫힌 way                                 | 47,153 |
| └ multipolygon relation                    | 152    |
| amenity=parking 점(node, 전국, 적재 안 함) | 6,374  |
| 서울 면 (in_seoul)                         | 4,554  |
| 서울 경계에 걸친 면 (안팎에 모두 있음)     | 3      |
| 서울 면 중 gu 없음                         | 0      |
| 서울 면 중 2개 이상 자치구와 내부가 만나는 면 | 6      |

MakeValid 결과가 빈 도형이 된 면은 0개라, 원본 면 47,305개가 모두 적재됐다.

자치구별 서울 면 (많은 순). 면/km²는 자치구 경계 면적(5179) 기준.

| 순위 | 자치구   | 면  | 면적 합 m² | 면적 중앙값 m² | 면/km² |
| ---- | -------- | --- | ---------- | -------------- | ------ |
| 1    | 용산구   | 930 | 314,326    | 140            | 42.7   |
| 2    | 강서구   | 298 | 539,539    | 474            | 7.2    |
| 3    | 동대문구 | 265 | 178,243    | 330            | 18.3   |
| 4    | 중랑구   | 264 | 178,479    | 268            | 14.6   |
| 5    | 노원구   | 247 | 274,029    | 717            | 6.9    |
| 6    | **강남구** | **246** | **319,166** | **556**    | **6.1** |
| 7    | 중구     | 242 | 184,775    | 439            | 24.3   |
| 8    | 종로구   | 202 | 166,127    | 515            | 8.4    |
| 9    | 서대문구 | 192 | 88,627     | 267            | 10.8   |
| 10   | 서초구   | 187 | 402,879    | 1,067          | 4.0    |
| 11   | 송파구   | 182 | 401,481    | 658            | 5.4    |
| 12   | 은평구   | 172 | 140,084    | 423            | 5.8    |
| 13   | 양천구   | 127 | 176,689    | 502            | 7.3    |
| 14   | 성북구   | 122 | 97,261     | 497            | 4.9    |
| 15   | 성동구   | 118 | 134,380    | 389            | 7.4    |
| 16   | 광진구   | 115 | 130,274    | 272            | 6.7    |
| 17   | 동작구   | 115 | 94,918     | 260            | 6.8    |
| 18   | 마포구   | 109 | 205,037    | 607            | 4.6    |
| 19   | 관악구   | 90  | 73,955     | 304            | 3.0    |
| 20   | 도봉구   | 70  | 73,919     | 627            | 3.4    |
| 21   | 금천구   | 66  | 72,393     | 644            | 5.1    |
| 22   | 강북구   | 63  | 46,415     | 266            | 2.7    |
| 23   | 영등포구 | 60  | 186,180    | 691            | 2.5    |
| 24   | 구로구   | 49  | 70,808     | 933            | 2.4    |
| 25   | 강동구   | 23  | 36,423     | 1,093          | 0.9    |

### 2. 원본 유효성과 MakeValid

| 범위 | 면     | 원본 무효 | MakeValid 뒤 타입이 바뀜 | 조각 수가 바뀜 | 빈 결과 |
| ---- | ------ | --------- | ----------------------- | -------------- | ------- |
| 전국 | 47,305 | 16        | 13                      | 11             | 0       |
| 서울 | 4,554  | 1         | 0                       | 0              | 0       |

- 무효 이유는 16개 모두 `Self-intersection`이다. 14개가 relation, 2개가 way(842351167, 967817780)다.
- 타입이 바뀐 13개는 모두 relation이다. 원본 MultiPolygon이 MakeValid 뒤 GEOMETRYCOLLECTION(POLYGON 1~4개 + LINESTRING 1~53개)이 됐고, `ST_CollectionExtract(…, 3)`로 POLYGON만 남겼다.
  - 원본 조각 → 남은 조각: 2 → 1이 6개, 1 → 1이 3개, 3 → 1이 3개, 10 → 4가 1개
- 나머지 3개는 MakeValid 뒤에도 MULTIPOLYGON이다. 이 중 way 842351167은 조각 1 → 2가 됐다.
- 서울에서 무효였던 면은 relation 19002981(동작구, name `Dongjak Station Parking Lot`, surface, 6,477m², 조각 2 → 2) 하나다.
- 적재 뒤 `geom`·`geom_5179`의 무효 도형은 0이다.

### 3. 도형

조각·구멍 (모든 행이 MultiPolygon 타입으로 저장됨. "조각 2개 이상"은 그중 실제로 폴리곤이 2개 이상인 것)

| 범위    | 면     | 조각 2개 이상 | 비율  | 최대 조각 | 구멍 있음 |
| ------- | ------ | ------------- | ----- | --------- | --------- |
| 서울    | 4,554  | 9             | 0.20% | 16        | 7         |
| 서울 밖 | 42,751 | 34            | 0.08% | 14        | 48        |

꼭짓점 수 (`ST_NPoints`, 닫는 점 포함. 사각형 = 5)

| 범위 | 면     | p50 | p90 | p99 | 최대 | 최소 | 합      |
| ---- | ------ | --- | --- | --- | ---- | ---- | ------- |
| 전국 | 47,305 | 6   | 13  | 27  | 219  | 4    | 369,942 |
| 서울 | 4,554  | 5   | 11  | 24  | 155  | 4    | 32,531  |

- 서울 면 중 꼭짓점 5개·조각 1개·구멍 없는 면(사각형)은 2,563개(56.3%)다. 그중 면적이 자기 외접 사각형(5179)과 1% 안으로 같은 면, 즉 좌표축에 거의 나란한 직사각형은 21개다.

면적 (EPSG:5179, m²)

| 범위 | 면     | p50   | p90     | p99      | 최대      | 최소 | 10m² 미만 | 6,400m² 이상 |
| ---- | ------ | ----- | ------- | -------- | --------- | ---- | --------- | ------------ |
| 전국 | 47,305 | 774.2 | 3,983.1 | 15,999.3 | 354,374.2 | 2.31 | 12        | 2,392        |
| 서울 | 4,554  | 340.6 | 2,253.9 | 9,700.5  | 60,695.5  | 2.31 | 5         | 107          |

서울에서 가장 큰 면 5개

| osm             | name                          | parking | 자치구 | 면적 m² | 꼭짓점 |
| --------------- | ----------------------------- | ------- | ------ | ------- | ------ |
| way/227085076   | 김포국제공항 국내선 제1주차장 | –       | 강서구 | 60,695  | 88     |
| way/386001059   | 탄천공영주차장                | surface | 송파구 | 54,919  | 8      |
| way/856228583   | –                             | surface | 강서구 | 38,973  | 52     |
| way/64922037    | 목동공영주차장                | surface | 양천구 | 36,923  | 16     |
| way/38170294    | –                             | –       | 마포구 | 28,765  | 13     |

서울에서 꼭짓점이 가장 많은 면 5개

| osm              | name                          | parking | 자치구 | 면적 m² | 꼭짓점 |
| ---------------- | ----------------------------- | ------- | ------ | ------- | ------ |
| relation/19002981 | Dongjak Station Parking Lot  | surface | 동작구 | 6,477   | 155    |
| way/227085076    | 김포국제공항 국내선 제1주차장 | –       | 강서구 | 60,695  | 88     |
| relation/9424980 | Military Car Parking          | –       | 용산구 | 3,823   | 87     |
| way/1377942647   | –                             | layby   | 성북구 | 957     | 69     |
| way/1112709041   | –                             | –       | 송파구 | 7,071   | 63     |

parking 태그 종류별 (서울에 있는 값 + 서울 0개인 값 중 전국 2개 이상. 전국 1개뿐인 값 12개는 아래 줄에 묶음)

| parking               | 서울 면 | 서울 면적 중앙값 m² | 전국 면 | 전국 면적 중앙값 m² |
| --------------------- | ------- | ------------------- | ------- | ------------------- |
| (태그 없음)           | 3,706   | 307.7               | 39,091  | 739.5               |
| surface               | 515     | 613.0               | 6,362   | 1,012.9             |
| multi-storey          | 172     | 831.0               | 816     | 1,272.3             |
| street_side           | 102     | 177.9               | 696     | 230.5               |
| underground           | 46      | 251.2               | 204     | 248.5               |
| rooftop               | 4       | 1,834.4             | 50      | 1,892.0             |
| lane                  | 4       | 794.6               | 24      | 154.1               |
| layby                 | 4       | 664.5               | 11      | 957.2               |
| carports              | 1       | 262.7               | 35      | 245.2               |
| garage_boxes          | 0       | –                   | 2       | 612.5               |
| sheds                 | 0       | –                   | 2       | 187.1               |
| 그 밖의 값 12개(각 1) | 0       | –                   | 12      | –                   |

- 그 밖의 값 12개 중 9개는 한글 주차장 이름이다(예: `공영주차장`, `팔봉산관광지주차장`). 나머지 3개는 `on_kerb`, `parking`, `pier`다.
- 서울 면의 access: 태그 없음 4,257, private 86, customers 85, yes 58, permissive 45, permit 11, unknown 7, no 5.
- 서울 면 중 name 있음: 257 / 4,554.

### 4. 겹침 (서울 면끼리)

두 면의 내부가 만나는 쌍(`ST_Relate(a, b, 'T********')`, 5179)만 센다. 경계만 닿는 쌍은 뺐다.

| 관계                  | 쌍 | 겹친 면적 합 m² | 겹친 면적 중앙값 m² | 겹친 면적 / 작은 쪽 면적 (중앙값) |
| --------------------- | -- | --------------- | ------------------- | --------------------------------- |
| 포함 (한쪽이 다른 쪽 안) | 6  | 14,349          | 1,419.6             | 1.000                             |
| 부분 겹침             | 9  | 11,379          | 0.6                 | 0.002                             |
| 합                    | 15 | 25,728          | 335.1               | 0.989                             |

- 같은 도형(ST_Equals)인 쌍은 0이다.
- 겹침에 든 면: 28 / 4,554. 그중 26개는 다른 면 1개와, 2개는 다른 면 2개와 내부가 만난다. 3개 이상과 만나는 면은 없다.
- 2개 이상 주차장에 동시에 속하는 면적은 25,728m²다. 서울 주차장 합집합 면적은 4,560,680m²다.
- 포함 6쌍의 parking 조합: (없음) + multi-storey 3, (없음) + (없음) 2, (없음) + underground 1.

대표 예 (관계별 겹친 면적 큰 순)

| 관계      | 면 A (name, parking, m²)                                    | 면 B (name, parking, m²)                                       | 겹친 m² |
| --------- | ----------------------------------------------------------- | -------------------------------------------------------------- | ------- |
| 포함      | way/418851270 (서울아산병원중앙주차장, –, 26,825)           | way/1313537995 (–, multi-storey, 8,007)                        | 8,007   |
| 포함      | way/1173096801 (–, –, 8,385)                                | way/1173096805 (–, –, 2,533)                                   | 2,533   |
| 포함      | way/474108832 (–, –, 5,546)                                 | way/474131927 (–, multi-storey, 1,609)                         | 1,609   |
| 부분 겹침 | way/264040018 (–, surface, 28,314)                          | way/1159647113 (김포국제공항 국내선청사 제2주차장, multi-storey, 9,580) | 9,577   |
| 부분 겹침 | way/1124502625 (화랑대역환승공영주차장, multi-storey, 1,481) | way/1124502628 (–, –, 6,351)                                   | 1,465   |
| 부분 겹침 | way/1054396643 (–, –, 499)                                  | way/1054720176 (–, underground, 1,539)                         | 335     |

### 5. 시뮬레이터 주차장과 실제 데이터

코드(읽기만):
- [common/.../geo/ParkingLot.java](../../common/src/main/java/com/fms/common/geo/ParkingLot.java) `defaults()` (21~26행)
  - 주차장 2개: `parking-gangnam` (37.4979, 127.0276), `parking-yeoksam` (37.5006, 127.0364)
  - 모양: 각각 중심에서 상하좌우 40m (`halfMeters`)
  - `toGeofence()`(28~38행)는 `GeoMath.metersToLat/Lon`으로 위경도 축에 나란한 사각형 폴리곤(꼭짓점 5, 닫는 점 포함)을 만든다
- [simulator/.../scenario/ScenarioGenerator.java](../../simulator/src/main/java/com/fms/simulator/scenario/ScenarioGenerator.java)
  - 기본 생성자가 `ParkingLot.defaults()`를 쓴다
  - 차량마다 두 주차장 중 하나를 골라, 중심에서 1~2km 떨어진 점 → 주차장 중심 → 다른 1~2km 점으로 움직인다
  - 판정은 `BruteForceGeofenceIndex`로 한다

| 항목                         | 시뮬레이터                                  | 실제 데이터 (서울)                                           |
| ---------------------------- | ------------------------------------------- | ------------------------------------------------------------ |
| 주차장 수                    | 2                                           | 4,554 (전국 47,305)                                          |
| 모양                         | 축에 나란한 정사각형, 꼭짓점 5              | 꼭짓점 p50 5 · p90 11 · p99 24 · 최대 155. 사각형 2,563개 중 축에 거의 나란한 직사각형 21개 |
| 면적                         | 80m × 80m = 6,400m² (두 개 같음)            | p50 340.6m², p90 2,253.9m². 6,400m² 미만이 97.7%                  |
| 조각·구멍                    | 없음                                        | 조각 2개 이상 9개, 구멍 있음 7개                              |
| 서로 겹침                    | 없음 (두 중심 거리 834m)                    | 15쌍 (포함 6, 부분 9)                                         |
| 시뮬레이터 중심점을 담는 실제 면 | –                                       | 두 점 모두 0개                                               |
| 시뮬레이터 사각형과 만나는 실제 면 | –                                     | 두 사각형 모두 0개                                           |
| 가장 가까운 실제 면          | –                                           | gangnam: way/1046781588 (1,394m², 꼭짓점 9), 333m. yeoksam: way/1571864576 (415m², 꼭짓점 5), 342m |
| 중심에서 500m 안의 실제 면   | –                                           | gangnam 18개, yeoksam 6개                                    |

- 두 시뮬레이터 중심점은 모두 강남구 경계 안이다. gangnam 점에서 가장 가까운 실제 면의 gu는 서초구다.
