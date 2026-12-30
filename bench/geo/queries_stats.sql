-- bench/geo/queries.sh 뒤에 실행: docker exec -i fms-postgres psql -U root -d fms -P pager=off < bench/geo/queries_stats.sql
-- geo-queries.md의 표 원본. 읽기만 한다.
\pset footer off
SET extra_float_digits = 1;

\echo '## kind별 덮는 주차장 수 (4326 / 5179)'
SELECT q.kind, count(*) AS 점,
       count(*) FILTER (WHERE cardinality(a.lots_4326) = 0) AS "4326_0",
       count(*) FILTER (WHERE cardinality(a.lots_4326) = 1) AS "4326_1",
       count(*) FILTER (WHERE cardinality(a.lots_4326) >= 2) AS "4326_2+",
       count(*) FILTER (WHERE cardinality(a.lots_5179) = 0) AS "5179_0",
       count(*) FILTER (WHERE cardinality(a.lots_5179) = 1) AS "5179_1",
       count(*) FILTER (WHERE cardinality(a.lots_5179) >= 2) AS "5179_2+",
       max(cardinality(a.lots_4326)) AS "4326_최대", max(cardinality(a.lots_5179)) AS "5179_최대"
FROM geo.query_point q JOIN geo.query_answer a USING (id)
GROUP BY q.kind ORDER BY min(q.id);

\echo '## near: 안쪽(앞 10,000) / 바깥쪽(뒤 10,000)'
WITH n AS (SELECT q.id, row_number() OVER (ORDER BY q.id) AS k, a.* FROM geo.query_point q JOIN geo.query_answer a USING (id) WHERE q.kind = 'near')
SELECT CASE WHEN k <= 10000 THEN '안쪽으로 민 점' ELSE '바깥쪽으로 민 점' END AS 쪽, count(*) AS 점,
       count(*) FILTER (WHERE cardinality(lots_4326) = 0) AS "4326_0",
       count(*) FILTER (WHERE cardinality(lots_4326) = 1) AS "4326_1",
       count(*) FILTER (WHERE cardinality(lots_4326) >= 2) AS "4326_2+",
       count(*) FILTER (WHERE cardinality(lots_5179) = 0) AS "5179_0",
       count(*) FILTER (WHERE cardinality(lots_5179) = 1) AS "5179_1",
       count(*) FILTER (WHERE cardinality(lots_5179) >= 2) AS "5179_2+",
       count(*) FILTER (WHERE lots_4326 <> lots_5179) AS 판정_다름
FROM n GROUP BY 1 ORDER BY 1 DESC;

\echo '## 4326 vs 5179 판정이 다른 점 (kind별)'
SELECT q.kind, count(*) AS 점, count(*) FILTER (WHERE a.lots_4326 <> a.lots_5179) AS 다름,
       count(*) FILTER (WHERE a.lots_4326 <> a.lots_5179 AND cardinality(a.lots_4326) > cardinality(a.lots_5179)) AS "4326에만_더",
       count(*) FILTER (WHERE a.lots_4326 <> a.lots_5179 AND cardinality(a.lots_4326) < cardinality(a.lots_5179)) AS "5179에만_더",
       count(*) FILTER (WHERE a.lots_4326 <> a.lots_5179 AND cardinality(a.lots_4326) = cardinality(a.lots_5179)) AS 개수같고_id다름
FROM geo.query_point q JOIN geo.query_answer a USING (id)
GROUP BY q.kind ORDER BY min(q.id);

\echo '## 다른 점: 그 점과 두 결과의 차집합 주차장 경계까지 거리 (5179, m)'
WITH d AS (
  SELECT q.id, q.kind, q.lon, q.lat, a.lots_4326, a.lots_5179,
         ARRAY(SELECT unnest(a.lots_4326) EXCEPT SELECT unnest(a.lots_5179)) AS only4326,
         ARRAY(SELECT unnest(a.lots_5179) EXCEPT SELECT unnest(a.lots_4326)) AS only5179,
         ST_Transform(q.geom, 5179) AS p5
  FROM geo.query_point q JOIN geo.query_answer a USING (id) WHERE a.lots_4326 <> a.lots_5179
)
SELECT d.kind, count(*) AS 다른_점,
       max((SELECT max(ST_Distance(ST_Boundary(p.geom_5179), d.p5)) FROM geo.parking_lot p WHERE p.id = ANY (d.only4326 || d.only5179))) AS 경계까지_최대_m,
       percentile_disc(0.5) WITHIN GROUP (ORDER BY (SELECT max(ST_Distance(ST_Boundary(p.geom_5179), d.p5)) FROM geo.parking_lot p WHERE p.id = ANY (d.only4326 || d.only5179))) AS 경계까지_중앙_m
FROM d GROUP BY d.kind ORDER BY min(d.id);

\echo '## 다른 점 예 (kind마다 앞에서 2개, id 순)'
WITH d AS (
  SELECT q.id, q.kind, q.lon, q.lat, a.lots_4326, a.lots_5179, ST_Transform(q.geom, 5179) AS p5,
         row_number() OVER (PARTITION BY q.kind ORDER BY q.id) AS rn
  FROM geo.query_point q JOIN geo.query_answer a USING (id) WHERE a.lots_4326 <> a.lots_5179
)
SELECT d.id, d.kind, d.lon::text AS lon, d.lat::text AS lat,
       array_to_string(d.lots_4326, ';') AS "4326", array_to_string(d.lots_5179, ';') AS "5179",
       (SELECT string_agg(p.id || ':' || to_char(ST_Distance(ST_Boundary(p.geom_5179), d.p5), 'FM0.000000000'), ' ')
        FROM geo.parking_lot p WHERE p.id = ANY (d.lots_4326 || d.lots_5179)) AS "경계까지_m (5179)"
FROM d WHERE d.rn <= 2 ORDER BY d.id;

\echo '## overlap 쌍별: 점 20개 중 두 면 모두에 덮인 점 (4326 / 5179)'
WITH o AS (
  SELECT q.id, row_number() OVER (ORDER BY q.id) AS r, a.lots_4326, a.lots_5179 FROM geo.query_point q JOIN geo.query_answer a USING (id) WHERE q.kind = 'overlap'
)
SELECT p.pair_no, p.a_id, p.b_id, round(p.inter_m2_4326::numeric, 2) AS "교차_m2(4326 영역을 5179로)",
       count(*) FILTER (WHERE o.lots_4326 @> ARRAY[p.a_id, p.b_id]) AS "둘다_4326",
       count(*) FILTER (WHERE o.lots_5179 @> ARRAY[p.a_id, p.b_id]) AS "둘다_5179",
       count(*) FILTER (WHERE cardinality(o.lots_4326) = 0) AS "없음_4326",
       count(*) FILTER (WHERE cardinality(o.lots_5179) = 0) AS "없음_5179"
FROM geo.query_overlap_pair p JOIN o ON o.r BETWEEN (p.pair_no - 1) * 20 + 1 AND p.pair_no * 20
GROUP BY p.pair_no, p.a_id, p.b_id, p.inter_m2_4326 ORDER BY p.pair_no;

\echo '## uniform: 덮인 비율'
SELECT round(100.0 * count(*) FILTER (WHERE cardinality(a.lots_4326) > 0) / count(*), 3) AS "4326_덮인_pct"
FROM geo.query_point q JOIN geo.query_answer a USING (id) WHERE q.kind = 'uniform';
