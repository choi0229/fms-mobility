-- bench/geo/load.sh 뒤에 실행: docker exec -i fms-postgres psql -U root -d fms -P pager=off < bench/geo/stats.sql
-- geo-data.md의 표 원본. 읽기만 한다(인덱스·테이블을 만들지 않음).
\pset footer off
\timing off

\echo '## 1. 개수'
SELECT 'amenity=parking 면 (전국)' AS 항목, count(*)::text AS 값 FROM geo.parking_lot
UNION ALL SELECT '  way', count(*)::text FROM geo.parking_lot WHERE osm_type = 'way'
UNION ALL SELECT '  relation', count(*)::text FROM geo.parking_lot WHERE osm_type = 'relation'
UNION ALL SELECT 'amenity=parking 점 (전국, 적재 안 함)', value FROM geo.load_meta WHERE key = 'parking_points'
UNION ALL SELECT '서울 면 (PointOnSurface가 서울 경계 안)', count(*)::text FROM geo.parking_lot WHERE in_seoul
UNION ALL SELECT '  서울 경계에 걸친 면 (안팎 모두)', count(*)::text FROM geo.parking_lot p, geo.boundary b
  WHERE b.admin_level = 4 AND ST_Intersects(p.geom, b.geom) AND NOT ST_Within(p.geom, b.geom)
UNION ALL SELECT '  서울인데 gu 없음', count(*)::text FROM geo.parking_lot WHERE in_seoul AND gu IS NULL
UNION ALL SELECT '  자치구 경계에 걸친 서울 면 (2개 이상 구와 내부 교차)', count(*)::text FROM (
  SELECT p.id FROM geo.parking_lot p JOIN geo.boundary b ON b.admin_level = 6 AND ST_Relate(p.geom, b.geom, 'T********')
  WHERE p.in_seoul GROUP BY p.id HAVING count(*) > 1) x;

\echo '## 1-1. 자치구별 면 (많은 순)'
SELECT gu, count(*) AS 면, round(sum(area_m2)) AS 면적합_m2,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY area_m2))::numeric) AS 면적_중앙_m2,
       round((count(*) / (ST_Area(ST_Transform(b.geom, 5179)) / 1e6))::numeric, 1) AS 면_per_km2
FROM geo.parking_lot p JOIN geo.boundary b ON b.admin_level = 6 AND b.name = p.gu
WHERE p.in_seoul GROUP BY gu, b.geom ORDER BY 면 DESC, gu;

\echo '## 2. 원본 유효성 (geo.parking_lot_validity, 전국 / 서울)'
SELECT '전국' AS 범위, count(*) AS 면, count(*) FILTER (WHERE NOT raw_valid) AS 원본_무효,
       count(*) FILTER (WHERE NOT raw_valid AND made_valid_type <> raw_type) AS MakeValid_타입_바뀜,
       count(*) FILTER (WHERE NOT raw_valid AND valid_parts <> raw_parts) AS 조각수_바뀜,
       count(*) FILTER (WHERE valid_empty) AS 빈_결과
FROM geo.parking_lot_validity
UNION ALL
SELECT '서울', count(*), count(*) FILTER (WHERE NOT v.raw_valid),
       count(*) FILTER (WHERE NOT v.raw_valid AND v.made_valid_type <> v.raw_type),
       count(*) FILTER (WHERE NOT v.raw_valid AND v.valid_parts <> v.raw_parts),
       count(*) FILTER (WHERE v.valid_empty)
FROM geo.parking_lot_validity v JOIN geo.parking_lot p USING (osm_type, osm_id) WHERE p.in_seoul;

\echo '## 2-1. 무효 이유 (전국, 좌표 뺀 앞부분) × MakeValid 결과 타입'
SELECT regexp_replace(raw_reason, '\[.*$', '') AS 이유, made_valid_type AS MakeValid_결과, count(*) AS 면,
       count(*) FILTER (WHERE valid_parts <> raw_parts) AS 조각수_바뀜
FROM geo.parking_lot_validity WHERE NOT raw_valid GROUP BY 1, 2 ORDER BY 3 DESC;

\echo '## 2-2. 무효였던 서울 면'
SELECT p.id, v.osm_type, v.osm_id, p.gu, v.raw_reason, v.made_valid_type, v.raw_parts || ' → ' || v.valid_parts AS 조각, round(p.area_m2) AS area_m2
FROM geo.parking_lot_validity v JOIN geo.parking_lot p USING (osm_type, osm_id) WHERE p.in_seoul AND NOT v.raw_valid ORDER BY p.id;

\echo '## 2-3. 변환 뒤 유효성'
SELECT count(*) FILTER (WHERE NOT ST_IsValid(geom)) AS geom_무효, count(*) FILTER (WHERE NOT ST_IsValid(geom_5179)) AS geom_5179_무효 FROM geo.parking_lot;

\echo '## 3. 도형: 조각·구멍'
SELECT CASE WHEN in_seoul THEN '서울' ELSE '서울 밖' END AS 범위, count(*) AS 면,
       count(*) FILTER (WHERE ST_NumGeometries(geom) > 1) AS 조각_2개_이상,
       round(100.0 * count(*) FILTER (WHERE ST_NumGeometries(geom) > 1) / count(*), 2) AS 조각_2개_이상_pct,
       max(ST_NumGeometries(geom)) AS 최대_조각,
       count(*) FILTER (WHERE ST_NRings(geom) > ST_NumGeometries(geom)) AS 구멍_있음
FROM geo.parking_lot GROUP BY in_seoul ORDER BY in_seoul DESC;

\echo '## 3-1. 꼭짓점 수 분포 (ST_NPoints, 닫는 점 포함)'
SELECT 범위, count(*) AS 면,
       percentile_disc(0.5) WITHIN GROUP (ORDER BY vertex_count) AS p50,
       percentile_disc(0.9) WITHIN GROUP (ORDER BY vertex_count) AS p90,
       percentile_disc(0.99) WITHIN GROUP (ORDER BY vertex_count) AS p99,
       max(vertex_count) AS 최대, min(vertex_count) AS 최소, sum(vertex_count) AS 합
FROM (SELECT '전국' AS 범위, vertex_count FROM geo.parking_lot
      UNION ALL SELECT '서울', vertex_count FROM geo.parking_lot WHERE in_seoul) x
GROUP BY 범위 ORDER BY 범위 DESC;

\echo '## 3-2. 면적 분포 (EPSG:5179, m2)'
SELECT 범위, count(*) AS 면,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY area_m2))::numeric, 1) AS p50,
       round((percentile_cont(0.9) WITHIN GROUP (ORDER BY area_m2))::numeric, 1) AS p90,
       round((percentile_cont(0.99) WITHIN GROUP (ORDER BY area_m2))::numeric, 1) AS p99,
       round(max(area_m2)::numeric, 1) AS 최대, round(min(area_m2)::numeric, 2) AS 최소,
       count(*) FILTER (WHERE area_m2 < 10) AS 미만_10m2,
       count(*) FILTER (WHERE area_m2 >= 6400) AS 이상_6400m2
FROM (SELECT '전국' AS 범위, area_m2 FROM geo.parking_lot
      UNION ALL SELECT '서울', area_m2 FROM geo.parking_lot WHERE in_seoul) x
GROUP BY 범위 ORDER BY 범위 DESC;

\echo '## 3-3. 가장 큰 서울 면 5개'
SELECT id, osm_type, osm_id, name, parking, gu, round(area_m2) AS area_m2, vertex_count
FROM geo.parking_lot WHERE in_seoul ORDER BY area_m2 DESC LIMIT 5;

\echo '## 3-4. 꼭짓점이 가장 많은 서울 면 5개'
SELECT id, osm_type, osm_id, name, parking, gu, round(area_m2) AS area_m2, vertex_count
FROM geo.parking_lot WHERE in_seoul ORDER BY vertex_count DESC, id LIMIT 5;

\echo '## 3-5. parking 종류별 (서울 / 전국)'
SELECT COALESCE(parking, '(없음)') AS parking,
       count(*) FILTER (WHERE in_seoul) AS 서울_면,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY area_m2) FILTER (WHERE in_seoul))::numeric, 1) AS 서울_면적_중앙,
       count(*) AS 전국_면,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY area_m2))::numeric, 1) AS 전국_면적_중앙
FROM geo.parking_lot GROUP BY 1 ORDER BY 서울_면 DESC, 전국_면 DESC;

\echo '## 3-6. access·name (서울)'
SELECT COALESCE(access, '(없음)') AS access, count(*) AS 면 FROM geo.parking_lot WHERE in_seoul GROUP BY 1 ORDER BY 2 DESC;
SELECT count(*) FILTER (WHERE name IS NOT NULL) AS name_있음, count(*) AS 면 FROM geo.parking_lot WHERE in_seoul;

\echo '## 4. 겹침 (서울 면끼리, 내부가 만나는 쌍 = ST_Relate T********, 경계만 닿는 쌍 제외)'
CREATE TEMP TABLE pair AS
SELECT a.id AS a_id, b.id AS b_id, a.osm_type || '/' || a.osm_id AS a_osm, b.osm_type || '/' || b.osm_id AS b_osm,
       a.area_m2 AS a_area, b.area_m2 AS b_area, a.parking AS a_parking, b.parking AS b_parking, a.name AS a_name, b.name AS b_name,
       CASE WHEN ST_Equals(a.geom_5179, b.geom_5179) THEN '같은 도형'
            WHEN ST_Contains(a.geom_5179, b.geom_5179) OR ST_Contains(b.geom_5179, a.geom_5179) THEN '포함'
            ELSE '부분 겹침' END AS 관계,
       ST_Area(ST_Intersection(a.geom_5179, b.geom_5179)) AS inter_m2,
       ST_Intersection(a.geom_5179, b.geom_5179) AS inter
FROM geo.parking_lot a JOIN geo.parking_lot b
  ON a.id < b.id AND a.in_seoul AND b.in_seoul AND a.geom_5179 && b.geom_5179
 AND ST_Relate(a.geom_5179, b.geom_5179, 'T********');

SELECT 관계, count(*) AS 쌍, round(sum(inter_m2)) AS 겹친_면적합_m2,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY inter_m2))::numeric, 1) AS 겹친_면적_중앙_m2,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY inter_m2 / LEAST(a_area, b_area)))::numeric, 3) AS 작은쪽_대비_중앙
FROM pair GROUP BY ROLLUP(관계) ORDER BY 관계 NULLS LAST;

SELECT count(DISTINCT id) AS 겹침에_든_면, (SELECT count(*) FROM geo.parking_lot WHERE in_seoul) AS 서울_면
FROM (SELECT a_id AS id FROM pair UNION ALL SELECT b_id FROM pair) x;

\echo '## 4-1. 겹침 차수: 한 면이 몇 개의 다른 면과 내부가 만나나'
SELECT 상대수, count(*) AS 면 FROM (
  SELECT id, count(*) AS 상대수 FROM (SELECT a_id AS id FROM pair UNION ALL SELECT b_id FROM pair) x GROUP BY id) y
GROUP BY 상대수 ORDER BY 상대수;

\echo '## 4-2. 2개 이상 주차장에 속하는 면적 / 서울 주차장 면적(합집합)'
SELECT round(ST_Area(ST_Union(inter))) AS 겹친_곳_m2,
       (SELECT round(ST_Area(ST_Union(geom_5179))) FROM geo.parking_lot WHERE in_seoul) AS 주차장_합집합_m2
FROM pair;

\echo '## 4-3. 관계별 예 (겹친 면적 큰 순 3개씩)'
SELECT 관계, a_osm, b_osm, a_name, b_name, a_parking, b_parking, round(a_area) AS a_m2, round(b_area) AS b_m2, round(inter_m2) AS 겹침_m2
FROM (SELECT *, row_number() OVER (PARTITION BY 관계 ORDER BY inter_m2 DESC) AS rn FROM pair) x
WHERE rn <= 3 ORDER BY 관계, inter_m2 DESC;

\echo '## 4-4. 포함 쌍의 parking 조합'
SELECT COALESCE(a_parking, '(없음)') || ' + ' || COALESCE(b_parking, '(없음)') AS 조합, count(*) AS 쌍
FROM pair WHERE 관계 = '포함' GROUP BY 1 ORDER BY 2 DESC LIMIT 8;

\echo '## 5. 시뮬레이터 주차장 (ParkingLot.defaults: 중심 ± 40m 정사각형) 자리의 실제 데이터'
WITH sim(id, lat, lon) AS (VALUES ('parking-gangnam', 37.4979, 127.0276), ('parking-yeoksam', 37.5006, 127.0364)),
sq AS (
  SELECT id, lat, lon, ST_Buffer(ST_Transform(ST_SetSRID(ST_MakePoint(lon, lat), 4326), 5179), 40, 'endcap=square') AS g
  FROM sim)
SELECT s.id,
       (SELECT count(*) FROM geo.parking_lot p WHERE ST_Intersects(p.geom, ST_SetSRID(ST_MakePoint(s.lon, s.lat), 4326))) AS 중심점을_포함하는_면,
       (SELECT count(*) FROM geo.parking_lot p WHERE ST_Intersects(p.geom_5179, s.g)) AS 정사각형과_만나는_면,
       (SELECT round(min(ST_Distance(p.geom_5179, ST_Transform(ST_SetSRID(ST_MakePoint(s.lon, s.lat), 4326), 5179)))) FROM geo.parking_lot p WHERE p.in_seoul) AS 가장_가까운_면_m,
       (SELECT count(*) FROM geo.parking_lot p WHERE p.in_seoul AND ST_DWithin(p.geom_5179, ST_Transform(ST_SetSRID(ST_MakePoint(s.lon, s.lat), 4326), 5179), 500)) AS 반경_500m_면,
       (SELECT gu FROM geo.parking_lot p WHERE p.in_seoul ORDER BY p.geom_5179 <-> ST_Transform(ST_SetSRID(ST_MakePoint(s.lon, s.lat), 4326), 5179) LIMIT 1) AS 가까운_면_gu
FROM sq s;

WITH sim(id, lat, lon) AS (VALUES ('parking-gangnam', 37.4979, 127.0276), ('parking-yeoksam', 37.5006, 127.0364))
SELECT s.id, p.osm_type || '/' || p.osm_id AS 가장_가까운_면, p.name, p.parking, round(p.area_m2) AS area_m2, p.vertex_count,
       round(ST_Distance(p.geom_5179, ST_Transform(ST_SetSRID(ST_MakePoint(s.lon, s.lat), 4326), 5179))) AS 거리_m
FROM sim s CROSS JOIN LATERAL (
  SELECT * FROM geo.parking_lot p WHERE p.in_seoul
  ORDER BY p.geom_5179 <-> ST_Transform(ST_SetSRID(ST_MakePoint(s.lon, s.lat), 4326), 5179) LIMIT 1) p;

SELECT round(100.0 * count(*) FILTER (WHERE area_m2 < 6400) / count(*), 1) AS 서울_면_중_6400m2_미만_pct FROM geo.parking_lot WHERE in_seoul;
