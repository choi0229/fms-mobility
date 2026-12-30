#!/usr/bin/env bash
# 공간 인덱스 벤치마크 (4단계 3번, 마일스톤 5). 결과는 bench/geo/results/에 쓴다.
#
#   bench/geo/bench.sh
#
# 순서
#   1. 환경 기록 (하드웨어·OS·전원·JDK·Docker·git)
#   2. geo.parking_lot GiST 확인 (없으면 bench/geo/gist.sql로 만든다)
#   3. jmhJar 빌드
#   4. fms-postgres 말고 돌고 있는 컨테이너를 멈춘다 (끝나면, 실패해도 다시 켠다)
#   5. 정확도 확인 (AccuracyCheck). 하나라도 다르면 측정하지 않고 끝낸다
#   6. 만들기 (BuildBenchmark, SingleShotTime 10회)
#   7. 메모리 (MemoryReport, JOL)
#   8. 질의 (QueryBenchmark): SampleTime·Throughput × 스레드 1·3
#   9. PostGIS 테이블·GiST 크기
#
# 입력: data/geo/{seoul-parking.geojson, korea-parking.geojson, queries.csv, answers-4326.csv} (git 제외)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
OUT=bench/geo/results
mkdir -p "$OUT"
LOG=$OUT/bench.log
: > "$LOG"
exec > >(tee -a "$LOG") 2>&1

export JAVA_HOME=$(/usr/libexec/java_home -v 21)
export PATH="$JAVA_HOME/bin:$PATH"
JAR=geo-bench/build/libs/geo-bench-0.0.1-SNAPSHOT-jmh.jar
JVM="-Xms4g -Xmx4g -Dgeo.data.dir=$ROOT/data/geo"
JMH_QUERY="-f 2 -wi 5 -w 2s -i 5 -r 2s"
JMH_BUILD="-f 1 -wi 0 -i 10"

step() { echo; echo "[$(date '+%F %T')] $*"; }
psql() { docker exec -i fms-postgres psql -U root -d fms -P pager=off -X "$@"; }

T0=$(date +%s)
caffeinate -i -w $$ &   # 측정 중 잠자기 방지

step "1. 환경"
system_profiler SPHardwareDataType 2>/dev/null | grep -E 'Model Name|Model Identifier|Chip|Total Number of Cores|Memory:'
sw_vers
pmset -g batt | head -2
pmset -g | grep -E 'lowpowermode' || true
pmset -g therm || true
java -version 2>&1
docker info --format 'docker server {{.ServerVersion}}, VM cpus {{.NCPU}}, VM mem {{.MemTotal}}, {{.OperatingSystem}} {{.Architecture}}'
docker inspect fms-postgres --format 'fms-postgres image {{.Config.Image}} platform {{.Platform}} {{.Image}}'
psql -At -c "SELECT version()" -c "SELECT postgis_full_version()"
git rev-parse --abbrev-ref HEAD
git rev-parse --short HEAD
git status --short
shasum -a 256 data/geo/seoul-parking.geojson data/geo/korea-parking.geojson data/geo/queries.csv data/geo/answers-4326.csv

step "2. geo.parking_lot GiST"
if [ "$(psql -At -c "SELECT count(*) FROM pg_indexes WHERE schemaname='geo' AND indexname='parking_lot_geom_gist'")" != 1 ]; then
  echo "GiST 없음 → bench/geo/gist.sql"
  psql < bench/geo/gist.sql
fi
psql -At -c "SELECT indexname || ' | ' || indexdef FROM pg_indexes WHERE schemaname='geo' AND tablename='parking_lot' ORDER BY 1"

step "3. jmhJar"
./gradlew :geo-bench:jmhJar -q
ls -l "$JAR"

step "4. 다른 컨테이너 멈춤"
STOPPED=$(docker ps --format '{{.Names}}' | grep -vx fms-postgres || true)
restart() {
  if [ -n "$STOPPED" ]; then
    step "다른 컨테이너 다시 켬: $(echo $STOPPED)"
    docker start $STOPPED
    docker ps --format '{{.Names}}\t{{.Status}}'
  fi
  step "총 소요 $(( $(date +%s) - T0 ))s"
}
trap restart EXIT
if [ -n "$STOPPED" ]; then
  echo "멈춤: $(echo $STOPPED)"
  docker stop $STOPPED
fi
docker ps --format '{{.Names}}\t{{.Status}}'

step "5. 정확도"
java $JVM -cp "$JAR" com.fms.geo.bench.AccuracyCheck 2>&1 | grep -v '^SLF4J' | tee "$OUT/accuracy.txt"
grep -q '전부 일치' "$OUT/accuracy.txt" || { echo "불일치 → 측정하지 않음"; exit 1; }

step "6. 만들기 (BuildBenchmark $JMH_BUILD)"
java -jar "$JAR" BuildBenchmark $JMH_BUILD -rf json -rff "$OUT/build.json" -jvmArgs "$JVM"

step "7. 메모리 (JOL)"
java $JVM -Djdk.attach.allowAttachSelf=true -XX:+EnableDynamicAgentLoading -cp "$JAR" com.fms.geo.bench.MemoryReport 2>&1 | tee "$OUT/memory.txt"

for t in 1 3; do
  step "8. 질의 SampleTime, 스레드 $t ($JMH_QUERY)"
  java -jar "$JAR" QueryBenchmark -bm sample -tu us -t $t $JMH_QUERY -rf json -rff "$OUT/query-sample-t$t.json" -jvmArgs "$JVM"
  step "8. 질의 Throughput, 스레드 $t ($JMH_QUERY)"
  java -jar "$JAR" QueryBenchmark -bm thrpt -tu s -t $t $JMH_QUERY -rf json -rff "$OUT/query-thrpt-t$t.json" -jvmArgs "$JVM"
done

step "9. PostGIS 크기"
psql -c "
SELECT c.relname, pg_total_relation_size(c.oid) AS total_bytes, pg_size_pretty(pg_total_relation_size(c.oid)) AS total,
       pg_relation_size(c.oid) AS table_bytes, pg_size_pretty(pg_relation_size(c.oid)) AS table_only,
       (SELECT string_agg(i.relname || ' ' || pg_relation_size(i.oid) || ' (' || pg_size_pretty(pg_relation_size(i.oid)) || ')', ', ' ORDER BY i.relname)
          FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid WHERE x.indrelid = c.oid) AS indexes,
       c.reltuples::bigint AS rows
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE (n.nspname, c.relname) IN (('geo_test', 'bench_seoul'), ('geo', 'parking_lot'))
ORDER BY 1" | tee "$OUT/postgis-size.txt"
psql -c "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid IN ('geo.parking_lot'::regclass, 'geo_test.bench_seoul'::regclass) AND attnum > 0 AND NOT attisdropped ORDER BY attrelid, attnum" | tee -a "$OUT/postgis-size.txt"
pmset -g therm || true
