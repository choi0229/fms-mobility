-- 공간 질의 검증·벤치마크용 질의 점(geo.query_point)과 PostGIS 정답(geo.query_answer)을 만든다.
-- bench/geo/queries.sh가 실행한다. 다시 돌리면 두 테이블을 지우고 같은 값으로 다시 만든다.
--
-- 난수: md5('geo-queries-v1:' || 이름 || ':' || k)의 앞 52비트 / 2^52 → [0, 1) (pg_temp.u)
--       ST_GeneratePoints는 seed 인자를 준다(같은 seed면 같은 점)
-- 주차장 고르기: 서울 면(in_seoul)을 id 순으로 1..N 번호 매기고 floor(u × N) + 1 (개수 균등)
-- geo.parking_lot에는 인덱스를 만들지 않는다. 정답 계산용 GiST는 임시 테이블 cand에만 만들고 끝에 지운다.
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
SET extra_float_digits = 1;

DROP TABLE IF EXISTS geo.query_answer, geo.query_point, geo.query_overlap_pair;

CREATE FUNCTION pg_temp.u(salt text, k int) RETURNS float8 LANGUAGE sql IMMUTABLE AS $$
  SELECT (('x' || substr(md5('geo-queries-v1:' || salt || ':' || k), 1, 13))::bit(52)::bigint)::float8 / 4503599627370496.0
$$;

CREATE TEMP TABLE lot AS
SELECT row_number() OVER (ORDER BY id)::int AS rn, id, geom, geom_5179 FROM geo.parking_lot WHERE in_seoul;
SELECT count(*) AS n FROM lot \gset

-- kind_no: 1 uniform, 2 inside, 3 near, 4 vertex, 5 edge, 6 overlap. (ord1, ord2)는 kind 안 순서
CREATE TEMP TABLE q (kind_no int, kind text, ord1 bigint, ord2 bigint, lon float8, lat float8);

-- uniform: 서울 경계(admin_level 4, 4326) 안 균일 (경위도 공간에서 균일)
INSERT INTO q
SELECT 1, 'uniform', 0, (d).path[1], ST_X((d).geom), ST_Y((d).geom)
FROM (SELECT ST_Dump(ST_GeneratePoints(geom, 50000, 1)) AS d FROM geo.boundary WHERE admin_level = 4) x;

-- inside: k = 1..20,000마다 주차장을 고르고(개수 균등), 그 bbox(4326) 안 균일 후보 j = 1, 2, …를 차례로 만들어
--         ST_Contains(geom, 후보)인 첫 후보를 쓴다(기각 표집). ST_GeneratePoints는 다각형에 따라 요청한 개수와
--         다르게 돌려줘서(서울 면 7개에서 −3~+1) 쓰지 않았다. 후보는 1~50을 먼저, 못 찾은 k만 51~20,000
CREATE TEMP TABLE inside_pick AS
SELECT k, l.id AS lot_id, l.geom, ST_XMin(l.geom) AS x0, ST_YMin(l.geom) AS y0,
       ST_XMax(l.geom) - ST_XMin(l.geom) AS w, ST_YMax(l.geom) - ST_YMin(l.geom) AS h
FROM generate_series(1, 20000) k JOIN lot l ON l.rn = floor(pg_temp.u('inside', k) * :n)::int + 1;

CREATE TEMP TABLE inside_hit (k int PRIMARY KEY, j int, lot_id int, x float8, y float8);
INSERT INTO inside_hit
SELECT DISTINCT ON (k) k, j, lot_id, x, y
FROM (SELECT p.k, g.j, p.lot_id, p.geom, p.x0 + pg_temp.u('inside-x:' || g.j, p.k) * p.w AS x, p.y0 + pg_temp.u('inside-y:' || g.j, p.k) * p.h AS y
      FROM inside_pick p, generate_series(1, 50) g(j)) c
WHERE ST_Contains(geom, ST_SetSRID(ST_MakePoint(x, y), 4326))
ORDER BY k, j;
INSERT INTO inside_hit
SELECT DISTINCT ON (k) k, j, lot_id, x, y
FROM (SELECT p.k, g.j, p.lot_id, p.geom, p.x0 + pg_temp.u('inside-x:' || g.j, p.k) * p.w AS x, p.y0 + pg_temp.u('inside-y:' || g.j, p.k) * p.h AS y
      FROM inside_pick p LEFT JOIN inside_hit h USING (k), generate_series(51, 20000) g(j) WHERE h.k IS NULL) c
WHERE ST_Contains(geom, ST_SetSRID(ST_MakePoint(x, y), 4326))
ORDER BY k, j;
SELECT count(*) AS inside_points, max(j) AS inside_max_attempt, count(*) FILTER (WHERE j > 50) AS inside_over_50 FROM inside_hit;

INSERT INTO q SELECT 2, 'inside', k, 0, x, y FROM inside_hit;

-- near: 경계(5179) 위 한 점 P(둘레 길이 기준 균일)에서 법선 방향으로 d ∈ (0, 5]m.
--       k ≤ 10,000은 안쪽, 나머지는 바깥쪽으로 민다. 안쪽 = P에서 법선 방향 0.01m 점이 그 면에 덮이는 쪽
CREATE TEMP TABLE ring AS
SELECT l.rn, (r).path AS path, (r).geom AS ring, ST_Length((r).geom) AS len
FROM lot l, LATERAL ST_Dump(ST_Boundary(l.geom_5179)) r;

WITH k AS (
  SELECT k, floor(pg_temp.u('near-lot', k) * :n)::int + 1 AS rn, pg_temp.u('near-f', k) AS f,
         5 * (1 - pg_temp.u('near-d', k)) AS d, k <= 10000 AS inward
  FROM generate_series(1, 20000) k
), r AS (
  SELECT rn, path, ring, len, sum(len) OVER (PARTITION BY rn ORDER BY path) - len AS c0, sum(len) OVER (PARTITION BY rn) AS tot
  FROM ring
), sel AS (
  SELECT k.*, r.ring, r.len, least(greatest((k.f * r.tot - r.c0) / r.len, 0), 1) AS lf
  FROM k JOIN r ON r.rn = k.rn AND k.f * r.tot >= r.c0 AND k.f * r.tot < r.c0 + r.len
), geo1 AS (
  SELECT s.*, ST_LineInterpolatePoint(ring, lf) AS p,
         ST_LineInterpolatePoint(ring, greatest(lf - 0.01 / len, 0)) AS a,
         ST_LineInterpolatePoint(ring, least(lf + 0.01 / len, 1)) AS b
  FROM sel s
), nrm AS (
  SELECT g.*, -(ST_Y(b) - ST_Y(a)) / sqrt((ST_X(b) - ST_X(a))^2 + (ST_Y(b) - ST_Y(a))^2) AS nx,
               (ST_X(b) - ST_X(a)) / sqrt((ST_X(b) - ST_X(a))^2 + (ST_Y(b) - ST_Y(a))^2) AS ny
  FROM geo1 g
), side AS (
  SELECT n.*, CASE WHEN ST_Covers(l.geom_5179, ST_SetSRID(ST_MakePoint(ST_X(p) + 0.01 * nx, ST_Y(p) + 0.01 * ny), 5179))
                   THEN 1 ELSE -1 END AS in_sign
  FROM nrm n JOIN lot l USING (rn)
), pt AS (
  SELECT k, ST_Transform(ST_SetSRID(ST_MakePoint(ST_X(p) + s * d * nx, ST_Y(p) + s * d * ny), 5179), 4326) AS g
  FROM (SELECT *, CASE WHEN inward THEN in_sign ELSE -in_sign END AS s FROM side) x
)
INSERT INTO q SELECT 3, 'near', k, 0, ST_X(g), ST_Y(g) FROM pt;

-- vertex: 주차장을 고르고 그 꼭짓점(4326, ST_DumpPoints 순서, 닫는 점 포함) 중 하나를 그대로
CREATE TEMP TABLE vtx AS
SELECT l.rn, (p).path AS path, ST_X((p).geom) AS x, ST_Y((p).geom) AS y,
       row_number() OVER (PARTITION BY l.rn ORDER BY (p).path) AS idx,
       count(*) OVER (PARTITION BY l.rn) AS npts
FROM lot l, LATERAL ST_DumpPoints(l.geom) p;

WITH k AS (SELECT k, floor(pg_temp.u('vertex-lot', k) * :n)::int + 1 AS rn, pg_temp.u('vertex-i', k) AS f FROM generate_series(1, 2000) k)
INSERT INTO q
SELECT 4, 'vertex', k.k, 0, v.x, v.y
FROM k JOIN vtx v ON v.rn = k.rn AND v.idx = floor(k.f * v.npts)::int + 1;

-- edge: 주차장을 고르고 변(같은 고리의 이웃한 두 꼭짓점) 하나를 개수 균등으로, t ∈ [0, 1)로 보간 (4326 double 연산)
CREATE TEMP TABLE seg AS
SELECT rn, x1, y1, x2, y2, row_number() OVER (PARTITION BY rn ORDER BY path) AS sidx, count(*) OVER (PARTITION BY rn) AS nseg
FROM (SELECT rn, path, x AS x1, y AS y1,
             lead(x) OVER w AS x2, lead(y) OVER w AS y2
      FROM vtx WINDOW w AS (PARTITION BY rn, path[1], path[2] ORDER BY path[3])) s
WHERE x2 IS NOT NULL;

WITH k AS (SELECT k, floor(pg_temp.u('edge-lot', k) * :n)::int + 1 AS rn, pg_temp.u('edge-s', k) AS f, pg_temp.u('edge-t', k) AS t
           FROM generate_series(1, 2000) k)
INSERT INTO q
SELECT 5, 'edge', k.k, 0, s.x1 + k.t * (s.x2 - s.x1), s.y1 + k.t * (s.y2 - s.y1)
FROM k JOIN seg s ON s.rn = k.rn AND s.sidx = floor(k.f * s.nseg)::int + 1;

-- overlap: 서울 면끼리 내부가 만나는 쌍(5179, geo-data.md 4절과 같은 정의)을 (a.id, b.id) 순으로 1..15 번호 매기고,
--          4326 교차 영역(폴리곤만) 안에 쌍마다 20개. seed = 쌍 번호
CREATE TEMP TABLE pair AS
SELECT row_number() OVER (ORDER BY a.id, b.id)::int AS pair_no, a.id AS a_id, b.id AS b_id,
       ST_CollectionExtract(ST_Intersection(a.geom, b.geom), 3) AS inter
FROM lot a JOIN lot b ON a.id < b.id AND a.geom_5179 && b.geom_5179 AND ST_Relate(a.geom_5179, b.geom_5179, 'T********');

INSERT INTO q
SELECT 6, 'overlap', p.pair_no, (d).path[1], ST_X((d).geom), ST_Y((d).geom)
FROM pair p, LATERAL ST_Dump(ST_GeneratePoints(p.inter, 20, p.pair_no)) d;

CREATE TABLE geo.query_point AS
SELECT row_number() OVER (ORDER BY kind_no, ord1, ord2)::int AS id, kind, lon, lat,
       ST_SetSRID(ST_MakePoint(lon, lat), 4326)::geometry(Point, 4326) AS geom
FROM q;
ALTER TABLE geo.query_point ADD PRIMARY KEY (id);

-- overlap 점이 어느 쌍에서 나왔는지 (문서용)
CREATE TABLE geo.query_overlap_pair AS
SELECT p.pair_no, p.a_id, p.b_id, ST_Area(ST_Transform(p.inter, 5179)) AS inter_m2_4326,
       (SELECT count(*) FROM q WHERE q.kind_no = 6 AND q.ord1 = p.pair_no) AS points
FROM pair p;

-- 정답: ST_Covers(geom, 점 4326), ST_Covers(geom_5179, ST_Transform(점, 5179))
-- 후보는 서울 경계 bbox를 0.01°(약 1km) 넓힌 상자와 bbox가 만나는 면. GiST는 이 임시 테이블에만
CREATE TEMP TABLE cand AS
SELECT p.id, p.geom, p.geom_5179 FROM geo.parking_lot p, geo.boundary b
WHERE b.admin_level = 4 AND p.geom && ST_Expand(ST_Envelope(b.geom), 0.01);
CREATE INDEX cand_geom ON cand USING gist (geom);
CREATE INDEX cand_geom_5179 ON cand USING gist (geom_5179);
ANALYZE cand;

CREATE TABLE geo.query_answer AS
SELECT q.id,
       ARRAY(SELECT c.id FROM cand c WHERE ST_Covers(c.geom, q.geom) ORDER BY c.id) AS lots_4326,
       ARRAY(SELECT c.id FROM cand c WHERE ST_Covers(c.geom_5179, q.p5179) ORDER BY c.id) AS lots_5179
FROM (SELECT id, geom, ST_Transform(geom, 5179) AS p5179 FROM geo.query_point) q;
ALTER TABLE geo.query_answer ADD PRIMARY KEY (id);

SELECT count(*) AS cand_lots FROM cand;
DROP TABLE cand;
ANALYZE geo.query_point;
ANALYZE geo.query_answer;

SELECT kind, count(*) FROM geo.query_point GROUP BY kind ORDER BY min(id);
