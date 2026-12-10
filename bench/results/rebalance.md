# v3 리밸런스 4c: 비우는 도중 인스턴스 늘리기·정상 종료·강제 종료

밀린 v5000을 비우는 도중에 인스턴스를 늘리거나 죽이고, 누락·중복·멈춘 시간·정확도를 기록했다. 이 문서는 관찰만 적는다.

## 조건

- 코드: 브랜치 `bench/v3-rebalance`, HEAD `fdbd15f` (Merge #30).
  - v3-event·simulator bootJar는 12-10 11:42 빌드다.
  - `29a06df`..HEAD 사이에 `v3-event/src/main`·`simulator/src/main`·빌드 파일 변경이 없어서 다시 빌드하지 않았다.
- 라이브러리 (bootJar 안): Spring Boot 3.5.7, spring-kafka 3.3.10, kafka-clients 3.9.1.
- 기계: Apple M5, 10코어, 16GiB. Docker VM CPU 10개·메모리 7.75GiB.
- 실행 시각: 2026-12-10 16:51~17:20.

### 컨슈머 설정 (실제 값: 앱 기동 로그의 `ConsumerConfig values`, application.yml, `KafkaConsumerConfig`)

| 항목                                                | 값                                                                                                                                                    | 출처                                         |
| --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| group.id                                            | v3-event                                                                                                                                              | application.yml `${spring.application.name}` |
| group.protocol                                      | classic                                                                                                                                               | 기동 로그                                    |
| partition.assignment.strategy                       | [RangeAssignor, CooperativeStickyAssignor] (kafka-clients 기본)                                                                                       | 기동 로그                                    |
| 실제 프로토콜                                       | range: `Successfully synced group … protocol='range'` → eager. 리밸런스 때 모든 멤버가 모든 파티션을 반납했다가 다시 받는다 (아래 OUT·TERM·KILL 로그) | 기동 로그                                    |
| session.timeout.ms                                  | 45000                                                                                                                                                 | 기동 로그 (기본값)                           |
| heartbeat.interval.ms                               | 3000                                                                                                                                                  | 기동 로그 (기본값)                           |
| max.poll.interval.ms                                | 300000                                                                                                                                                | 기동 로그 (기본값)                           |
| max.poll.records                                    | 500                                                                                                                                                   | 기동 로그 (기본값)                           |
| group.instance.id                                   | null (정적 멤버십 안 씀)                                                                                                                              | 기동 로그                                    |
| internal.leave.group.on.close                       | true                                                                                                                                                  | 기동 로그                                    |
| enable.auto.commit                                  | false                                                                                                                                                 | 기동 로그                                    |
| auto.offset.reset                                   | earliest                                                                                                                                              | application.yml                              |
| listener concurrency                                | 3 (인스턴스당)                                                                                                                                        | `--spring.kafka.listener.concurrency=3`      |
| AckMode                                             | MANUAL. 커밋은 컨테이너가 아니라 `OffsetCommitter`가 `consumer.commitSync(offsets)`로 한다                                                            | `KafkaConsumerConfig`                        |
| 커밋 주기                                           | `v3.offset.commit-interval: 1s`. 레코드를 처리할 때 주기가 된 파티션만(`maybeCommit`), 유휴·반납 직전에는 바로(`commitNow`) 커밋한다                  | application.yml, `OffsetCommitter`           |
| 커밋 위치                                           | `OffsetTracker.committable`: 안전 위치(그 앞 오프셋이 모두 끝난 위치)까지                                                                             | `OffsetCommitter`                            |
| 에러 핸들러                                         | `DefaultErrorHandler(FixedBackOff(1s, 무제한))`                                                                                                       | `KafkaConsumerConfig`                        |
| idle-event-interval / poll-timeout / partition idle | 1s / 500ms / 1500ms                                                                                                                                   | application.yml                              |
| server.shutdown                                     | 설정 없음. 로그에 `GracefulShutdown : Commencing graceful shutdown`이 찍힌다                                                                          | TERM 로그                                    |

### 리밸런스 때 하는 일 (`OffsetRebalanceListener`·`SequenceReorderBuffer.onPartitionsReset`, 읽기만)

- **`onPartitionsRevokedBeforeCommit` (정상 반납)**: 다음 순서로 처리한다.
  1. `committer.commitNow`: 안전 위치까지 커밋.
  2. `orderingStrategy.onPartitionsReset`: 재정렬 버퍼를 버린다.
  3. `tracker.reset`.
  4. 로그 `[rebalance] revoked [...]`.
- **`onPartitionsLost` (그룹에서 쫓겨남)**: 커밋 없이 `onPartitionsReset` → `tracker.reset`. 로그 `[rebalance] lost [...]`.
- **`onPartitionsAssigned`**: `onPartitionsReset` → `tracker.reset` → `holdRegistry.clear()` (보류 차량은 DB에서 다시 읽음). 이 리스너가 찍는 로그는 없다.
  - kafka-clients가 `Adding newly assigned partitions: …`를 찍는다.
- **`SequenceReorderBuffer.onPartitionsReset`** (hybrid도 이 클래스, `skipByWatermark=true`):
  - 파티션별 `lastAdvanceMs`·`lastTick`·`maxLast`·차량 큐를 지운다.
  - 지운 큐에 묶음이 있었으면 `[reorder] drop queues partition={p} chunks={n} (re-read from committed offset)`를 찍는다.
- **중복**: 이미 처리한 묶음이 다시 오면 `ProcessOutcome.DUPLICATE`가 된다.
  - `processingStats.duplicateSkipped()`가 `/admin/stats` duplicatesSkipped를 올린다.
  - 로그는 `[dedup] skip {차량}#{번호} partition={p} offset={o}`다.
- **커밋 실패**: `CommitFailedException`이면 `[commit] rejected …` (WARN).
- **SIGTERM 때 실제 순서** (TERM r1 v3-b 로그): 컨슈머 스레드마다 아래 순서다.
  1. `Revoke previously assigned partitions` → `[reorder] drop queues` → `[rebalance] revoked`.
  2. `sending LeaveGroup request to coordinator` → `Consumer stopped`.
  3. 그 뒤 Tomcat graceful shutdown, JPA·Hikari 종료.
  - commitNow의 `[commit]` 로그는 debug라 보이지 않는다.

### 실행 1회 = `bench/rebalance/run.sh {S0|OUT|TERM|KILL} {회차}` (bench/saturation/drain.sh 바탕)

1. **reset**: v3 앱 1개(기본 설정) 기동 → `DELETE /admin/reset`(TRUNCATE) → 4개 테이블 `autovacuum_enabled = false` → 앱 종료 → 컨슈머 그룹 LAG 합 0 확인.
2. **쌓기**: 앱을 모두 끈 채 `simulator --mode=replay --in=data/golden/seed42-v5000 --target=v3 --chaos=reordered --chaos-seed=1 --concurrency=8 --speed=Infinity`.
   - failed 0이고 끝 오프셋 합 증가 = 161,894인지 확인한다.
3. **기동**: 기동 직전 통계 → `pre_start_stats.txt`. 샘플러(`bench/saturation/sample.py`) → 시나리오의 처음 인스턴스 기동 → health UP → `simulator --mode=verify --await-timeout=900 --await-poll=5000 --label={시나리오}`.
   - 앱 인자: `--v3.ordering.mode=hybrid --v3.ordering.allowed-lateness=20s --v3.ordering.gap-timeout=3s --spring.kafka.listener.concurrency=3`.
   - v3-a는 `--server.port=8083 --v3.instance-id=v3-a`, v3-b는 `--server.port=8084 --v3.instance-id=v3-b`.
   - verify는 v3-a(8083)의 `/admin/stats`를 부른다. processed는 DB chunk_log 행 수다.
4. **병렬 감시 (1초 간격)**:
   - 통계: chunk_log `n_live_tup` ≥ 10,000이면 4개 테이블 `autovacuum_enabled = true` (drain.sh STATS=Y와 같다). 스크립트가 끝날 때 `RESET`.
   - 이벤트: chunk_log `n_live_tup`(pg_stat_user_tables)이 50,000을 넘으면 이벤트를 일으키고, 시각·n_live를 meta에 남긴다.
   - 행 수를 `count(*)`로 세지 않은 것은 chunk_log seq_scan을 늘리지 않으려고다. 이벤트 시각까지의 실제 행 수는 분석에서 processed_at으로 셌다.
5. **시나리오**:
   - S0: 2인스턴스(v3-a, v3-b) 기동. 이벤트 시각만 기록한다.
   - OUT: v3-a만 기동 → 이벤트 때 v3-b 기동 (health UP 시각 기록).
   - TERM: 2인스턴스 → 이벤트 때 v3-b에 `kill -TERM`. 프로세스가 끝난 시각을 기록한다.
   - KILL: 2인스턴스 → 이벤트 때 v3-b에 `kill -9`. 프로세스가 끝난 시각을 기록한다.
6. **저장**: `bench/dlq/post.sh`(events·stats·group)는 v3-a로 한다. 끝날 때 v3-b가 살아 있으면(S0·OUT) `stats-b.json`도 남긴다.
   - 앱 로그는 인스턴스별로 모두 남긴다.
   - chunk_log(processed_by 포함)·status·vehicle_hold·DLQ 끝 오프셋·태그 줄(인스턴스별)·리밸런스 관련 줄·[dedup] 줄·WARN/ERROR 줄·결과 행.
7. **멈춤 조건**: await timeout, 결과 행 없음, 살아 있어야 할 앱이 죽음(S0·OUT: a·b, TERM·KILL: a), 쌓기 실패, 쌓기 전 LAG ≠ 0. 12실행 모두 해당 없음.

매트릭스 `bench/rebalance/sweep.sh`: 회차 바깥 루프, 회차마다 S0 → OUT → TERM → KILL. 3회 = 12실행.

이벤트 시점:

| 시나리오 | 기동 → 이벤트 | 이벤트 시각까지 처리 행 | 이벤트 뒤 일                    |
| -------- | ------------- | ----------------------- | ------------------------------- |
| S0       | 32.5~34.4s    | 50,728~54,374           | –                               |
| OUT      | 36.9~39.1s    | 50,841~54,026           | v3-b health UP +3.81~+4.50s     |
| TERM     | 35.2~36.5s    | 51,690~53,951           | v3-b 프로세스 종료 +0.34~+0.87s |
| KILL     | 34.4~36.5s    | 52,537~55,178           | v3-b 프로세스 종료 +0.13s       |

## 정의

- 시각은 이벤트 기준 초다 (+ 뒤, − 앞). 기동 = 처음 인스턴스의 app_start 중 가장 이른 것.
- **파티션 멈춤 (a)**: 그 파티션에서 이벤트 전 마지막 processed_at → 이벤트 뒤 첫 processed_at.
- **파티션 멈춤 (b)**: 이벤트 −5s ~ +120s 안에서 그 파티션의 연속한 processed_at 간격 중 가장 긴 것.
  - "처리 인스턴스"는 간격 앞 마지막 행 → 뒤 첫 행의 processed_by다.
  - chunk_log는 (vehicle_id, chunk_seq)당 한 행이라, 다시 전달된 묶음은 처음 처리한 인스턴스로 남는다.
- **전체 처리 멈춤**: 이벤트 −10s ~ +120s 안에서 연속한 processed_at(모든 파티션) 간격 중 가장 긴 것.
- **리밸런스 로그**:
  - kafka-clients `Revoke previously assigned partitions` / `Adding newly assigned partitions` / `Lost previously assigned partitions`.
  - 이 앱의 `[rebalance] revoked|lost`, `[reorder] drop queues|stall`.
  - 표의 `[rebalance] revoked` 줄 수에는 실행 끝에 앱을 끌 때의 반납도 들어 있다.
- **gap 포기 줄 (이벤트 뒤 30s 안)**: `[reorder] gap …` 줄(timeout·watermark 모두) 중 이벤트 0~30s 뒤 것.

## 결과 (`python3 bench/rebalance/analyze.py`)

## 시나리오별 요약 (3회 나란히, S0 대비)

| 시나리오 | 회차 수 | chunk_log 행                | 누락/중복/순서 오류                              | 오탐/트립                   | LATE            | [dedup] 줄 합      | 기동 → 마지막 처리 s  | S0 중앙값(81.3s) 대비 s | 전체 처리 멈춤 최장 s (이벤트 −10~+120s) | 파티션 멈춤 (b) 최장 s | drop queues 줄 | gap timeout 줄 |
| -------- | ------- | --------------------------- | ------------------------------------------------ | --------------------------- | --------------- | ------------------ | --------------------- | ----------------------- | ---------------------------------------- | ---------------------- | -------------- | -------------- |
| S0       | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 202 · 200 | 0 · 0 · 0          | 77.7 · 84.9 · 81.3    | -3.5 · +3.6 · +0.0      | 0.03 · 0.02 · 0.03                       | 0.05 · 0.02 · 0.04     | 0 · 0 · 0      | 0 · 0 · 0      |
| OUT      | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 201 · 200 · 200 | 7890 · 8026 · 7960 | 88.1 · 98.0 · 96.6    | +6.9 · +16.8 · +15.4    | 2.39 · 2.15 · 2.61                       | 4.08 · 5.63 · 5.78     | 6 · 6 · 6      | 0 · 0 · 0      |
| TERM     | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 8/99.9% · 7/99.9% · 7/99.9% | 201 · 200 · 200 | 8030 · 8026 · 7914 | 92.6 · 98.4 · 99.2    | +11.3 · +17.2 · +17.9   | 2.34 · 2.15 · 2.12                       | 5.43 · 6.41 · 7.28     | 6 · 6 · 6      | 0 · 0 · 0      |
| KILL     | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 200 | 4503 · 4966 · 4641 | 107.0 · 111.9 · 111.2 | +25.7 · +30.6 · +30.0   | 16.66 · 16.85 · 18.17                    | 46.09 · 47.56 · 48.05  | 0 · 0 · 0      | 0 · 0 · 0      |

## 실행별: 정확도·상태·포기

| 시나리오 | 회차 | chunk_log 행 | = 161,894 | 누락 / 중복 / 순서 오류 | 오탐 / P / R / 트립         | status                             | gap timeout 줄 | gap watermark 줄 | processed_by별 행         |
| -------- | ---- | ------------ | --------- | ----------------------- | --------------------------- | ---------------------------------- | -------------- | ---------------- | ------------------------- |
| S0       | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 80,187, v3-b 81,707  |
| S0       | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161692, 'LATE': 202} | 0              | 202              | v3-a 80,686, v3-b 81,208  |
| S0       | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 80,640, v3-b 81,254  |
| OUT      | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161693, 'LATE': 201} | 0              | 201              | v3-a 111,064, v3-b 50,830 |
| OUT      | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 109,943, v3-b 51,951 |
| OUT      | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 110,530, v3-b 51,364 |
| TERM     | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 8 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161693, 'LATE': 201} | 0              | 201              | v3-a 134,191, v3-b 27,703 |
| TERM     | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,135, v3-b 26,759 |
| TERM     | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,170, v3-b 26,724 |
| KILL     | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,133, v3-b 26,761 |
| KILL     | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,450, v3-b 26,444 |
| KILL     | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 134,182, v3-b 27,712 |

## 실행별: 중복

| 시나리오 | 회차 | [dedup] 줄 (인스턴스별) | 합   | duplicatesSkipped (/admin/stats, 끝날 때 살아 있는 인스턴스) | [dedup] 줄 시각 (이벤트 기준 s) | 재전달 묶음 위치 (인스턴스 파티션 개수 (오프셋))                                                                                                                                                                                                                       |
| -------- | ---- | ----------------------- | ---- | ------------------------------------------------------------ | ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                                                                                                                                                      |
| S0       | r2   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                                                                                                                                                      |
| S0       | r3   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                                                                                                                                                      |
| OUT      | r1   | a 4049 / b 3841         | 7890 | a 4049, b 3841                                               | +5.4 ~ +9.2                     | a p1 1,287개 (2030154~2031495, 범위 1,342); a p3 1,444개 (2071877~2073405, 범위 1,529); a p4 1,318개 (1971616~1972999, 범위 1,384); b p0 1,520개 (2120520~2122110, 범위 1,591); b p2 1,294개 (2076792~2078138, 범위 1,347); b p5 1,027개 (2009260~2010344, 범위 1,085) |
| OUT      | r2   | a 3923 / b 4103         | 8026 | a 3923, b 4103                                               | +6.7 ~ +10.8                    | a p1 1,392개 (2136689~2138143, 범위 1,455); a p2 1,312개 (2186075~2187426, 범위 1,352); a p4 1,219개 (2075753~2077031, 범위 1,279); b p0 1,469개 (2231419~2232966, 범위 1,548); b p3 1,497개 (2182979~2184548, 범위 1,570); b p5 1,137개 (2113261~2114452, 범위 1,192) |
| OUT      | r3   | a 3918 / b 4042         | 7960 | a 3918, b 4042                                               | +6.9 ~ +11.3                    | a p1 1,288개 (2243890~2245233, 범위 1,344); a p2 1,312개 (2295543~2296894, 범위 1,352); a p4 1,318개 (2180072~2181455, 범위 1,384); b p0 1,518개 (2342792~2344380, 범위 1,589); b p3 1,497개 (2294443~2296012, 범위 1,570); b p5 1,027개 (2218084~2219168, 범위 1,085) |
| TERM     | r1   | a 8030 / b 0            | 8030 | a 8030                                                       | +1.8 ~ +5.9                     | a p0 1,471개 (2148067~2149616, 범위 1,550); a p1 1,357개 (2055965~2057385, 범위 1,421); a p2 1,545개 (2103082~2104683, 범위 1,602); a p3 1,498개 (2099381~2100952, 범위 1,572); a p4 1,131개 (1996819~1998025, 범위 1,207); a p5 1,028개 (2035363~2036448, 범위 1,086) |
| TERM     | r2   | a 8026 / b 0            | 8026 | a 8026                                                       | +3.5 ~ +7.1                     | a p0 1,292개 (2259898~2261253, 범위 1,356); a p1 1,420개 (2162451~2163939, 범위 1,489); a p2 1,484개 (2212310~2213842, 범위 1,533); a p3 1,434개 (2211408~2212915, 범위 1,508); a p4 1,285개 (2100569~2101927, 범위 1,359); a p5 1,111개 (2140172~2141359, 범위 1,188) |
| TERM     | r3   | a 7914 / b 0            | 7914 | a 7914                                                       | +3.4 ~ +7.4                     | a p0 1,452개 (2369230~2370761, 범위 1,532); a p1 1,293개 (2271109~2272450, 범위 1,342); a p2 1,484개 (2321778~2323310, 범위 1,533); a p3 1,290개 (2323352~2324709, 범위 1,358); a p4 1,287개 (2204797~2206157, 범위 1,361); a p5 1,108개 (2244585~2245769, 범위 1,185) |
| KILL     | r1   | a 4503 / b 0            | 4503 | a 4503                                                       | +44.7 ~ +46.1                   | a p1 1,549개 (2082157~2083777, 범위 1,621); a p2 1,663개 (2130038~2131749, 범위 1,712); a p4 1,291개 (2022398~2023762, 범위 1,365)                                                                                                                                     |
| KILL     | r2   | a 4966 / b 0            | 4966 | a 4966                                                       | +46.0 ~ +47.6                   | a p1 1,436개 (2189098~2190607, 범위 1,510); a p3 1,801개 (2237190~2239066, 범위 1,877); a p4 1,729개 (2126041~2127837, 범위 1,797)                                                                                                                                     |
| KILL     | r3   | a 4641 / b 0            | 4641 | a 4641                                                       | +46.2 ~ +48.1                   | a p1 1,722개 (2296035~2297826, 범위 1,792); a p2 1,611개 (2349384~2351048, 범위 1,665); a p4 1,308개 (2231114~2232498, 범위 1,385)                                                                                                                                     |

## 실행별: 이벤트·리밸런스 타임라인 (이벤트 기준 s)

### S0 r1

- 이벤트: 기동 34.4s 뒤, n_live 52673, 이벤트 시각까지 processed_at 행 54,374.
- app-a: +56.05 revoke telemetry-2; +56.05 revoke telemetry-5; +56.05 revoke telemetry-1; +56.06 [rebalance] revoked [telemetry-2]; +56.06 [rebalance] revoked [telemetry-1]; +56.06 [rebalance] revoked [telemetry-5]
- app-b: +56.06 revoke telemetry-0; +56.06 revoke telemetry-3; +56.06 revoke telemetry-4; +56.06 [rebalance] revoked [telemetry-4]; +56.06 [rebalance] revoked [telemetry-0]; +56.06 [rebalance] revoked [telemetry-3]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +0.47)  | v3-b → v3-b       | v3-b 18,651                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +24.13) | v3-a → v3-a       | v3-a 17,701                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +11.22) | v3-a → v3-a       | v3-a 18,373                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +24.13) | v3-b → v3-b       | v3-b 18,832                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +24.12) | v3-b → v3-b       | v3-b 16,955                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.04 (시작 +24.12) | v3-a → v3-a       | v3-a 17,008                 |

### S0 r2

- 이벤트: 기동 34.3s 뒤, n_live 50776, 이벤트 시각까지 processed_at 행 51,995.
- app-a: +62.75 revoke telemetry-1; +62.75 revoke telemetry-3; +62.75 revoke telemetry-5; +62.75 [rebalance] revoked [telemetry-5]; +62.75 [rebalance] revoked [telemetry-3]; +62.75 [rebalance] revoked [telemetry-1]
- app-b: +62.75 revoke telemetry-4; +62.75 revoke telemetry-2; +62.75 revoke telemetry-0; +62.75 [rebalance] revoked [telemetry-4]; +62.75 [rebalance] revoked [telemetry-2]; +62.75 [rebalance] revoked [telemetry-0]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.02 (시작 +14.37) | v3-b → v3-b       | v3-b 19,142                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +9.50)  | v3-a → v3-a       | v3-a 18,000                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.02 (시작 +14.06) | v3-b → v3-b       | v3-b 18,682                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +9.50)  | v3-a → v3-a       | v3-a 19,313                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.02 (시작 +14.07) | v3-b → v3-b       | v3-b 17,338                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +9.50)  | v3-a → v3-a       | v3-a 17,424                 |

### S0 r3

- 이벤트: 기동 32.5s 뒤, n_live 50168, 이벤트 시각까지 processed_at 행 50,728.
- app-a: +57.22 revoke telemetry-4; +57.22 revoke telemetry-1; +57.22 revoke telemetry-3; +57.22 [rebalance] revoked [telemetry-3]; +57.22 [rebalance] revoked [telemetry-1]; +57.22 [rebalance] revoked [telemetry-4]
- app-b: +57.22 revoke telemetry-0; +57.22 revoke telemetry-2; +57.22 revoke telemetry-5; +57.22 [rebalance] revoked [telemetry-5]; +57.22 [rebalance] revoked [telemetry-0]; +57.22 [rebalance] revoked [telemetry-2]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +7.37) | v3-b → v3-b       | v3-b 19,345                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.04 (시작 +7.38) | v3-a → v3-a       | v3-a 18,236                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +7.37) | v3-b → v3-b       | v3-b 18,905                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.04 (시작 +7.37) | v3-a → v3-a       | v3-a 19,409                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.04 (시작 +7.37) | v3-a → v3-a       | v3-a 17,622                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +7.37) | v3-b → v3-b       | v3-b 17,649                 |

### OUT r1

- 이벤트: 기동 36.9s 뒤, n_live 53863, 이벤트 시각까지 processed_at 행 54,026. event_app_up_b +3.81s (ok)
- app-a: +5.24 revoke telemetry-4, telemetry-5; +5.24 drop queues partition=4 chunks=67; +5.24 drop queues partition=5 chunks=59; +5.24 [rebalance] revoked [telemetry-4, telemetry-5]; +5.32 revoke telemetry-2, telemetry-3; +5.32 drop queues partition=2 chunks=54; +5.32 drop queues partition=3 chunks=86; +5.32 [rebalance] revoked [telemetry-2, telemetry-3]; +5.39 revoke telemetry-0, telemetry-1; +5.39 drop queues partition=0 chunks=72; +5.39 drop queues partition=1 chunks=56; +5.39 [rebalance] revoked [telemetry-0, telemetry-1]; +5.39 assigned telemetry-4; +5.39 assigned telemetry-3; +5.39 assigned telemetry-1; +62.70 revoke telemetry-4; +62.70 revoke telemetry-1; +62.70 revoke telemetry-3; +62.70 [rebalance] revoked [telemetry-4]; +62.70 [rebalance] revoked [telemetry-3]; +62.70 [rebalance] revoked [telemetry-1]
- app-b: +5.40 assigned telemetry-5; +5.40 assigned telemetry-0; +5.40 assigned telemetry-2; +62.70 revoke telemetry-0; +62.70 revoke telemetry-2; +62.70 revoke telemetry-5; +62.70 [rebalance] revoked [telemetry-5]; +62.70 [rebalance] revoked [telemetry-2]; +62.70 [rebalance] revoked [telemetry-0]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 1.50 (-0.52 → +0.98)     | v3-a → v3-a       | 4.08 (시작 +5.11) | v3-a → v3-b       | v3-a 1,113, v3-b 17,487     |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.45 (시작 +5.39) | v3-a → v3-a       | v3-a 17,957                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 3.62 (시작 +5.32) | v3-a → v3-b       | v3-a 1,239, v3-b 17,325     |
| 3      | 1.49 (-0.59 → +0.90)     | v3-a → v3-a       | 2.94 (시작 +5.07) | v3-a → v3-a       | v3-a 18,677                 |
| 4      | 1.22 (-0.61 → +0.62)     | v3-a → v3-a       | 3.00 (시작 +4.78) | v3-a → v3-a       | v3-a 16,809                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 3.26 (시작 +5.24) | v3-a → v3-b       | v3-a 1,243, v3-b 16,018     |

### OUT r2

- 이벤트: 기동 39.0s 뒤, n_live 52050, 이벤트 시각까지 processed_at 행 51,878. event_app_up_b +4.50s (ok)
- app-a: +6.55 revoke telemetry-4, telemetry-5; +6.55 drop queues partition=4 chunks=61; +6.55 drop queues partition=5 chunks=56; +6.55 [rebalance] revoked [telemetry-4, telemetry-5]; +6.60 revoke telemetry-0, telemetry-1; +6.60 drop queues partition=0 chunks=80; +6.60 drop queues partition=1 chunks=64; +6.60 [rebalance] revoked [telemetry-0, telemetry-1]; +6.64 revoke telemetry-2, telemetry-3; +6.64 drop queues partition=2 chunks=41; +6.64 drop queues partition=3 chunks=75; +6.64 [rebalance] revoked [telemetry-2, telemetry-3]; +6.65 assigned telemetry-1; +6.65 assigned telemetry-2; +6.65 assigned telemetry-4; +71.48 revoke telemetry-1; +71.48 revoke telemetry-4; +71.48 revoke telemetry-2; +71.48 [rebalance] revoked [telemetry-1]; +71.48 [rebalance] revoked [telemetry-2]; +71.48 [rebalance] revoked [telemetry-4]
- app-b: +6.66 assigned telemetry-0; +6.66 assigned telemetry-5; +6.66 assigned telemetry-3; +71.48 revoke telemetry-5; +71.48 revoke telemetry-3; +71.48 revoke telemetry-0; +71.48 [rebalance] revoked [telemetry-5]; +71.48 [rebalance] revoked [telemetry-0]; +71.48 [rebalance] revoked [telemetry-3]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 5.55 (시작 +5.23) | v3-a → v3-b       | v3-a 1,154, v3-b 17,775     |
| 1      | 1.66 (-0.87 → +0.80)     | v3-a → v3-a       | 2.59 (시작 +6.60) | v3-a → v3-a       | v3-a 18,297                 |
| 2      | 1.66 (-0.87 → +0.79)     | v3-a → v3-a       | 2.38 (시작 +6.64) | v3-a → v3-a       | v3-a 18,964                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 5.63 (시작 +5.22) | v3-a → v3-b       | v3-a 1,152, v3-b 17,857     |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 3.48 (시작 +5.32) | v3-a → v3-a       | v3-a 17,135                 |
| 5      | 1.78 (-0.99 → +0.80)     | v3-a → v3-a       | 3.74 (시작 +6.54) | v3-a → v3-b       | v3-a 1,363, v3-b 16,319     |

### OUT r3

- 이벤트: 기동 39.1s 뒤, n_live 50467, 이벤트 시각까지 processed_at 행 50,841. event_app_up_b +4.04s (ok)
- app-a: +6.44 revoke telemetry-2, telemetry-3; +6.44 drop queues partition=2 chunks=41; +6.44 drop queues partition=3 chunks=75; +6.44 [rebalance] revoked [telemetry-2, telemetry-3]; +6.78 revoke telemetry-4, telemetry-5; +6.78 drop queues partition=4 chunks=67; +6.78 drop queues partition=5 chunks=59; +6.78 [rebalance] revoked [telemetry-4, telemetry-5]; +6.82 revoke telemetry-0, telemetry-1; +6.82 drop queues partition=0 chunks=72; +6.82 drop queues partition=1 chunks=57; +6.82 [rebalance] revoked [telemetry-0, telemetry-1]; +6.83 assigned telemetry-2; +6.83 assigned telemetry-4; +6.83 assigned telemetry-1; +66.67 revoke telemetry-4; +66.67 revoke telemetry-1; +66.67 revoke telemetry-2; +66.67 [rebalance] revoked [telemetry-4]; +66.67 [rebalance] revoked [telemetry-2]; +66.67 [rebalance] revoked [telemetry-1]
- app-b: +6.83 assigned telemetry-3; +6.83 assigned telemetry-5; +6.83 assigned telemetry-0; +66.67 revoke telemetry-0; +66.67 revoke telemetry-3; +66.67 revoke telemetry-5; +66.67 [rebalance] revoked [telemetry-3]; +66.67 [rebalance] revoked [telemetry-5]; +66.67 [rebalance] revoked [telemetry-0]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 4.68 (시작 +6.57) | v3-a → v3-b       | v3-a 1,751, v3-b 17,489     |
| 1      | 1.70 (-0.18 → +1.52)     | v3-a → v3-a       | 2.72 (시작 +6.82) | v3-a → v3-a       | v3-a 18,297                 |
| 2      | 1.78 (-0.01 → +1.77)     | v3-a → v3-a       | 3.20 (시작 +6.44) | v3-a → v3-a       | v3-a 18,963                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 5.78 (시작 +5.44) | v3-a → v3-b       | v3-a 1,560, v3-b 17,857     |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.99 (시작 +6.44) | v3-a → v3-a       | v3-a 17,454                 |
| 5      | 1.84 (-0.29 → +1.55)     | v3-a → v3-a       | 3.82 (시작 +6.78) | v3-a → v3-b       | v3-a 1,664, v3-b 16,018     |

### TERM r1

- 이벤트: 기동 35.2s 뒤, n_live 52001, 이벤트 시각까지 processed_at 행 53,951. event_signal TERM pid=18796; event_b_exited +0.65s
- app-a: +1.57 revoke telemetry-5; +1.57 drop queues partition=5 chunks=59; +1.57 [rebalance] revoked [telemetry-5]; +1.73 revoke telemetry-3; +1.73 drop queues partition=3 chunks=75; +1.73 [rebalance] revoked [telemetry-3]; +1.73 revoke telemetry-0; +1.73 drop queues partition=0 chunks=80; +1.73 [rebalance] revoked [telemetry-0]; +1.74 assigned telemetry-2, telemetry-3; +1.74 assigned telemetry-4, telemetry-5; +1.74 assigned telemetry-0, telemetry-1; +70.26 revoke telemetry-4, telemetry-5; +70.26 revoke telemetry-0, telemetry-1; +70.26 revoke telemetry-2, telemetry-3; +70.26 [rebalance] revoked [telemetry-2, telemetry-3]; +70.26 [rebalance] revoked [telemetry-4, telemetry-5]; +70.26 [rebalance] revoked [telemetry-0, telemetry-1]
- app-b: +0.51 revoke telemetry-2; +0.51 revoke telemetry-1; +0.51 drop queues partition=2 chunks=58; +0.51 drop queues partition=1 chunks=65; +0.51 [rebalance] revoked [telemetry-2]; +0.51 [rebalance] revoked [telemetry-1]; +0.55 revoke telemetry-4; +0.55 drop queues partition=4 chunks=77; +0.55 [rebalance] revoked [telemetry-4]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.64 (시작 +1.73) | v3-a → v3-a       | v3-a 18,848                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 4.60 (시작 +0.51) | v3-b → v3-a       | v3-a 17,478, v3-b 239       |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 5.43 (시작 +0.51) | v3-b → v3-a       | v3-a 18,151, v3-b 239       |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.66 (시작 +1.73) | v3-a → v3-a       | v3-a 18,933                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 4.55 (시작 +0.55) | v3-b → v3-a       | v3-a 16,809, v3-b 258       |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.51 (시작 +1.57) | v3-a → v3-a       | v3-a 16,988                 |

### TERM r2

- 이벤트: 기동 36.2s 뒤, n_live 50467, 이벤트 시각까지 processed_at 행 51,690. event_signal TERM pid=22148; event_b_exited +0.87s
- app-a: +3.41 revoke telemetry-3; +3.41 drop queues partition=3 chunks=76; +3.41 [rebalance] revoked [telemetry-3]; +3.46 revoke telemetry-0; +3.46 drop queues partition=0 chunks=65; +3.46 [rebalance] revoked [telemetry-0]; +3.51 revoke telemetry-5; +3.51 drop queues partition=5 chunks=78; +3.51 [rebalance] revoked [telemetry-5]; +3.52 assigned telemetry-0, telemetry-1; +3.52 assigned telemetry-4, telemetry-5; +3.52 assigned telemetry-2, telemetry-3; +71.51 revoke telemetry-2, telemetry-3; +71.51 revoke telemetry-4, telemetry-5; +71.51 revoke telemetry-0, telemetry-1; +71.51 [rebalance] revoked [telemetry-2, telemetry-3]; +71.51 [rebalance] revoked [telemetry-0, telemetry-1]; +71.51 [rebalance] revoked [telemetry-4, telemetry-5]
- app-b: +0.47 revoke telemetry-4; +0.47 drop queues partition=4 chunks=75; +0.47 [rebalance] revoked [telemetry-4]; +0.69 revoke telemetry-2; +0.69 drop queues partition=2 chunks=50; +0.69 [rebalance] revoked [telemetry-2]; +0.72 revoke telemetry-1; +0.72 drop queues partition=1 chunks=71; +0.72 [rebalance] revoked [telemetry-1]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.39 (시작 +3.46) | v3-a → v3-a       | v3-a 19,220                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 6.41 (시작 +0.72) | v3-b → v3-a       | v3-a 17,797, v3-b 322       |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 6.24 (시작 +0.69) | v3-b → v3-a       | v3-a 18,452, v3-b 302       |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.53 (시작 +3.41) | v3-a → v3-a       | v3-a 19,271                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 6.31 (시작 +0.47) | v3-b → v3-a       | v3-a 17,133, v3-b 203       |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.15 (시작 +3.51) | v3-a → v3-a       | v3-a 17,504                 |

### TERM r3

- 이벤트: 기동 36.5s 뒤, n_live 52218, 이벤트 시각까지 processed_at 행 53,065. event_signal TERM pid=25297; event_b_exited +0.34s
- app-a: +3.17 revoke telemetry-1; +3.17 drop queues partition=1 chunks=50; +3.17 [rebalance] revoked [telemetry-1]; +3.20 revoke telemetry-5; +3.20 drop queues partition=5 chunks=78; +3.20 [rebalance] revoked [telemetry-5]; +3.35 revoke telemetry-3; +3.35 drop queues partition=3 chunks=69; +3.35 [rebalance] revoked [telemetry-3]; +3.36 assigned telemetry-0, telemetry-1; +3.36 assigned telemetry-2, telemetry-3; +3.36 assigned telemetry-4, telemetry-5; +74.98 revoke telemetry-0, telemetry-1; +74.98 revoke telemetry-4, telemetry-5; +74.98 revoke telemetry-2, telemetry-3; +74.98 [rebalance] revoked [telemetry-4, telemetry-5]; +74.98 [rebalance] revoked [telemetry-0, telemetry-1]; +74.98 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: +0.06 revoke telemetry-0; +0.06 drop queues partition=0 chunks=81; +0.06 [rebalance] revoked [telemetry-0]; +0.12 revoke telemetry-2; +0.12 drop queues partition=2 chunks=50; +0.12 [rebalance] revoked [telemetry-2]; +0.26 revoke telemetry-4; +0.26 drop queues partition=4 chunks=75; +0.26 [rebalance] revoked [telemetry-4]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 6.88 (시작 +0.06)  | v3-b → v3-a       | v3-a 18,901, v3-b 22        |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.49 (시작 +3.17)  | v3-a → v3-a       | v3-a 17,873                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 7.28 (시작 +0.12)  | v3-b → v3-a       | v3-a 18,452, v3-b 47        |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.28 (시작 +3.35)  | v3-a → v3-a       | v3-a 18,976                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 6.83 (시작 +0.26)  | v3-b → v3-a       | v3-a 17,131, v3-b 121       |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.32 (시작 +20.68) | v3-a → v3-a       | v3-a 17,306                 |

### KILL r1

- 이벤트: 기동 34.4s 뒤, n_live 51776, 이벤트 시각까지 processed_at 행 53,244. event_signal KILL pid=19633; event_b_exited +0.13s
- app-a: +44.38 revoke telemetry-0; +44.38 [rebalance] revoked [telemetry-0]; +44.39 revoke telemetry-5; +44.39 [rebalance] revoked [telemetry-5]; +44.39 revoke telemetry-3; +44.39 [rebalance] revoked [telemetry-3]; +44.67 assigned telemetry-2, telemetry-3; +44.67 assigned telemetry-4, telemetry-5; +44.67 assigned telemetry-0, telemetry-1; +80.76 revoke telemetry-0, telemetry-1; +80.76 revoke telemetry-2, telemetry-3; +80.76 revoke telemetry-4, telemetry-5; +80.76 [rebalance] revoked [telemetry-0, telemetry-1]; +80.76 [rebalance] revoked [telemetry-2, telemetry-3]; +80.76 [rebalance] revoked [telemetry-4, telemetry-5]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +9.50)  | v3-a → v3-a       | v3-a 19,044                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 45.74 (시작 +0.00) | v3-b → v3-a       | v3-a 17,810, v3-b 2         |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 46.09 (시작 +0.00) | v3-b → v3-a       | v3-a 18,443, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +9.49)  | v3-a → v3-a       | v3-a 19,057                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 45.81 (시작 +0.00) | v3-b → v3-a       | v3-a 17,127, v3-b 1         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +9.50)  | v3-a → v3-a       | v3-a 17,164                 |

### KILL r2

- 이벤트: 기동 36.5s 뒤, n_live 50464, 이벤트 시각까지 processed_at 행 52,537. event_signal KILL pid=23020; event_b_exited +0.13s
- app-a: +45.77 revoke telemetry-0; +45.78 [rebalance] revoked [telemetry-0]; +45.78 revoke telemetry-5; +45.78 [rebalance] revoked [telemetry-5]; +45.89 revoke telemetry-2; +45.90 [rebalance] revoked [telemetry-2]; +45.91 assigned telemetry-0, telemetry-1; +45.91 assigned telemetry-4, telemetry-5; +45.91 assigned telemetry-2, telemetry-3; +52.42 stall partition=0 2510ms; +83.95 revoke telemetry-4, telemetry-5; +83.95 revoke telemetry-2, telemetry-3; +83.95 revoke telemetry-0, telemetry-1; +83.95 [rebalance] revoked [telemetry-0, telemetry-1]; +83.95 [rebalance] revoked [telemetry-4, telemetry-5]; +83.95 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.01 (시작 -3.51)  | v3-a → v3-a       | v3-a 19,104                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 47.30 (시작 +0.00) | v3-b → v3-a       | v3-a 17,850, v3-b 1         |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.01 (시작 -3.51)  | v3-a → v3-a       | v3-a 18,655                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 47.56 (시작 +0.00) | v3-b → v3-a       | v3-a 19,073, v3-b 1         |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 47.56 (시작 +0.00) | v3-b → v3-a       | v3-a 17,273, v3-b 2         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.01 (시작 -3.52)  | v3-a → v3-a       | v3-a 17,398                 |

### KILL r3

- 이벤트: 기동 36.5s 뒤, n_live 53970, 이벤트 시각까지 processed_at 행 55,178. event_signal KILL pid=26115; event_b_exited +0.13s
- app-a: +45.97 revoke telemetry-5; +45.97 [rebalance] revoked [telemetry-5]; +46.10 revoke telemetry-3; +46.10 [rebalance] revoked [telemetry-3]; +46.19 revoke telemetry-0; +46.19 [rebalance] revoked [telemetry-0]; +46.20 assigned telemetry-2, telemetry-3; +46.20 assigned telemetry-0, telemetry-1; +46.20 assigned telemetry-4, telemetry-5; +84.05 revoke telemetry-2, telemetry-3; +84.05 revoke telemetry-4, telemetry-5; +84.05 revoke telemetry-0, telemetry-1; +84.05 [rebalance] revoked [telemetry-0, telemetry-1]; +84.05 [rebalance] revoked [telemetry-2, telemetry-3]; +84.05 [rebalance] revoked [telemetry-4, telemetry-5]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.03 (시작 -2.94)  | v3-a → v3-a       | v3-a 18,561                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 48.05 (시작 +0.00) | v3-b → v3-a       | v3-a 17,495, v3-b 1         |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 47.68 (시작 +0.00) | v3-b → v3-a       | v3-a 18,085, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 -2.92)  | v3-a → v3-a       | v3-a 18,708                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 47.46 (시작 +0.00) | v3-b → v3-a       | v3-a 16,849, v3-b 2         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.03 (시작 -2.93)  | v3-a → v3-a       | v3-a 17,013                 |

## 실행별: 전체 처리 멈춤·10초 구간 처리량·끝까지 걸린 시간

| 시나리오 | 회차 | 전체 처리 멈춤 최장 s (이벤트 기준 시작) | 기동 → 첫 처리 s | 기동 → 마지막 처리 s | S0 중앙값 대비 s | 10초 구간 처리 묶음 (기동 기준, 굵게 = 이벤트가 든 구간)                                                                                     |
| -------- | ---- | ---------------------------------------- | ---------------- | -------------------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | 0.03 (시작 -9.67)                        | 6.73             | 77.7                 | -3.5             | 0s 2,420, 10s 15,573, 20s 24,811, **30s 25,829**, 40s 22,808, 50s 24,698, 60s 26,861, 70s 18,894                                             |
| S0       | r2   | 0.02 (시작 +9.50)                        | 6.97             | 84.9                 | +3.6             | 0s 2,954, 10s 14,429, 20s 23,797, **30s 24,709**, 40s 19,990, 50s 22,279, 60s 23,003, 70s 22,118, 80s 8,615                                  |
| S0       | r3   | 0.03 (시작 +7.38)                        | 6.77             | 81.3                 | +0.0             | 0s 2,761, 10s 16,892, 20s 24,771, **30s 21,774**, 40s 23,660, 50s 23,352, 60s 23,705, 70s 22,672, 80s 2,307                                  |
| OUT      | r1   | 2.39 (시작 +5.39)                        | 6.07             | 88.1                 | +6.9             | 0s 3,608, 10s 14,937, 20s 20,798, **30s 18,350**, 40s 12,553, 50s 22,620, 60s 24,625, 70s 25,716, 80s 18,687                                 |
| OUT      | r2   | 2.15 (시작 +6.64)                        | 5.90             | 98.0                 | +16.8            | 0s 3,180, 10s 12,622, 20s 18,882, **30s 18,416**, 40s 8,596, 50s 18,851, 60s 20,876, 70s 22,438, 80s 22,514, 90s 15,519                      |
| OUT      | r3   | 2.61 (시작 +6.82)                        | 6.15             | 96.6                 | +15.4            | 0s 3,017, 10s 12,028, 20s 19,197, **30s 17,715**, 40s 9,851, 50s 19,455, 60s 20,828, 70s 23,286, 80s 22,812, 90s 13,705                      |
| TERM     | r1   | 2.34 (시작 +1.73)                        | 6.49             | 92.6                 | +11.3            | 0s 2,685, 10s 14,136, 20s 23,990, **30s 17,777**, 40s 19,295, 50s 19,236, 60s 19,757, 70s 20,942, 80s 20,425, 90s 3,651                      |
| TERM     | r2   | 2.15 (시작 +3.51)                        | 6.49             | 98.4                 | +17.2            | 0s 2,032, 10s 13,636, 20s 22,271, **30s 20,422**, 40s 13,977, 50s 18,215, 60s 18,465, 70s 19,400, 80s 19,034, 90s 14,442                     |
| TERM     | r3   | 2.12 (시작 +3.35)                        | 6.53             | 99.2                 | +17.9            | 0s 2,367, 10s 12,488, 20s 22,023, **30s 21,838**, 40s 13,398, 50s 17,265, 60s 17,939, 70s 19,011, 80s 19,257, 90s 16,308                     |
| KILL     | r1   | 16.66 (시작 +29.09)                      | 6.66             | 107.0                | +25.7            | 0s 2,770, 10s 15,955, 20s 24,030, **30s 21,194**, 40s 18,747, 50s 20,247, 60s 5,571, 70s 0, 80s 19,510, 90s 19,861, 100s 14,009              |
| KILL     | r2   | 16.85 (시작 +30.45)                      | 7.03             | 111.9                | +30.6            | 0s 1,882, 10s 13,378, 20s 21,802, **30s 22,045**, 40s 17,581, 50s 18,643, 60s 12,367, 70s 0, 80s 11,425, 90s 19,378, 100s 20,529, 110s 2,864 |
| KILL     | r3   | 18.17 (시작 +29.30)                      | 7.16             | 111.2                | +30.0            | 0s 2,111, 10s 14,223, 20s 23,721, **30s 21,210**, 40s 17,714, 50s 19,611, 60s 10,875, 70s 0, 80s 11,287, 90s 19,084, 100s 19,915, 110s 2,143 |

## 실행별: 재정렬 버퍼·기타 로그

| 시나리오 | 회차 | drop queues 줄 | drop queues 시각·내용                                                                                                                                                                                                                                            | stall 줄  | stall 시각                        | gap 포기 줄 (이벤트 뒤 30s 안) | [rebalance] revoked 줄 | [rebalance] lost 줄 | [commit] rejected 줄 |
| -------- | ---- | -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- | --------------------------------- | ------------------------------ | ---------------------- | ------------------- | -------------------- |
| S0       | r1   | a 0 / b 0      | –                                                                                                                                                                                                                                                                | a 0 / b 0 | –                                 | a 56 / b 61                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| S0       | r2   | a 0 / b 0      | –                                                                                                                                                                                                                                                                | a 0 / b 0 | –                                 | a 59 / b 53                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| S0       | r3   | a 0 / b 0      | –                                                                                                                                                                                                                                                                | a 0 / b 0 | –                                 | a 64 / b 49                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r1   | a 6 / b 0      | a +5.24 drop queues partition=4 chunks=67; a +5.24 drop queues partition=5 chunks=59; a +5.32 drop queues partition=2 chunks=54; a +5.32 drop queues partition=3 chunks=86; a +5.39 drop queues partition=0 chunks=72; a +5.39 drop queues partition=1 chunks=56 | a 0 / b 0 | –                                 | a 59 / b 47                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r2   | a 6 / b 0      | a +6.55 drop queues partition=4 chunks=61; a +6.55 drop queues partition=5 chunks=56; a +6.60 drop queues partition=0 chunks=80; a +6.60 drop queues partition=1 chunks=64; a +6.64 drop queues partition=2 chunks=41; a +6.64 drop queues partition=3 chunks=75 | a 0 / b 0 | –                                 | a 50 / b 49                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r3   | a 6 / b 0      | a +6.44 drop queues partition=2 chunks=41; a +6.44 drop queues partition=3 chunks=75; a +6.78 drop queues partition=4 chunks=67; a +6.78 drop queues partition=5 chunks=59; a +6.82 drop queues partition=0 chunks=72; a +6.82 drop queues partition=1 chunks=57 | a 0 / b 0 | –                                 | a 50 / b 50                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r1   | a 3 / b 3      | a +1.57 drop queues partition=5 chunks=59; a +1.73 drop queues partition=3 chunks=75; a +1.73 drop queues partition=0 chunks=80; b +0.51 drop queues partition=2 chunks=58; b +0.51 drop queues partition=1 chunks=65; b +0.55 drop queues partition=4 chunks=77 | a 0 / b 0 | –                                 | a 103 / b 0                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r2   | a 3 / b 3      | a +3.41 drop queues partition=3 chunks=76; a +3.46 drop queues partition=0 chunks=65; a +3.51 drop queues partition=5 chunks=78; b +0.47 drop queues partition=4 chunks=75; b +0.69 drop queues partition=2 chunks=50; b +0.72 drop queues partition=1 chunks=71 | a 0 / b 0 | –                                 | a 104 / b 0                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r3   | a 3 / b 3      | a +3.17 drop queues partition=1 chunks=50; a +3.20 drop queues partition=5 chunks=78; a +3.35 drop queues partition=3 chunks=69; b +0.06 drop queues partition=0 chunks=81; b +0.12 drop queues partition=2 chunks=50; b +0.26 drop queues partition=4 chunks=75 | a 0 / b 0 | –                                 | a 104 / b 0                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r1   | a 0 / b 0      | –                                                                                                                                                                                                                                                                | a 0 / b 0 | –                                 | a 97 / b 0                     | a 6 / b 0              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r2   | a 0 / b 0      | –                                                                                                                                                                                                                                                                | a 1 / b 0 | a +52.42 stall partition=0 2510ms | a 91 / b 0                     | a 6 / b 0              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r3   | a 0 / b 0      | –                                                                                                                                                                                                                                                                | a 0 / b 0 | –                                 | a 97 / b 0                     | a 6 / b 0              | a 0 / b 0           | a 0 / b 0            |

## 실행별: DLQ·vehicle_hold·[infra]·[retry]·[conflict]·WARN/ERROR

| 시나리오 | 회차 | DLQ 메시지 | vehicle_hold 행 | [infra] | [retry] | [conflict] | 끝 LAG 합 | WARN/ERROR (숫자는 N, 상위 4) |
| -------- | ---- | ---------- | --------------- | ------- | ------- | ---------- | --------- | ----------------------------- |
| S0       | r1   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| S0       | r2   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| S0       | r3   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| OUT      | r1   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| OUT      | r2   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| OUT      | r3   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| TERM     | r1   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| TERM     | r2   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| TERM     | r3   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| KILL     | r1   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| KILL     | r2   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |
| KILL     | r3   | 0          | 0               | 0       | 0       | 0          | 0         | 없음                          |

## 통계 고정 확인

| 시나리오 | 회차 | 기동 직전 reltuples (chunk_log / vehicle_state / trip_event / vehicle_hold) | autovacuum 되돌림 (이벤트 기준) / 그때 n_live | chunk_log seq + / idx + (처리 구간) | seq 5초 표본당 최대 |
| -------- | ---- | --------------------------------------------------------------------------- | --------------------------------------------- | ----------------------------------- | ------------------- |
| S0       | r1   | -1 / -1 / -1 / -1                                                           | -17.4s / 11340                                | 78 / 160,278                        | 6                   |
| S0       | r2   | -1 / -1 / -1 / -1                                                           | -17.7s / 10296                                | 90 / 160,937                        | 6                   |
| S0       | r3   | -1 / -1 / -1 / -1                                                           | -16.0s / 12223                                | 90 / 160,127                        | 6                   |
| OUT      | r1   | -1 / -1 / -1 / -1                                                           | -20.7s / 11142                                | 102 / 168,444                       | 6                   |
| OUT      | r2   | -1 / -1 / -1 / -1                                                           | -21.2s / 12230                                | 108 / 168,454                       | 6                   |
| OUT      | r3   | -1 / -1 / -1 / -1                                                           | -22.5s / 10199                                | 108 / 168,097                       | 6                   |
| TERM     | r1   | -1 / -1 / -1 / -1                                                           | -18.0s / 10802                                | 102 / 169,312                       | 6                   |
| TERM     | r2   | -1 / -1 / -1 / -1                                                           | -18.6s / 12457                                | 114 / 169,803                       | 12                  |
| TERM     | r3   | -1 / -1 / -1 / -1                                                           | -18.4s / 10382                                | 102 / 168,578                       | 12                  |
| KILL     | r1   | -1 / -1 / -1 / -1                                                           | -17.8s / 12225                                | 120 / 165,000                       | 12                  |
| KILL     | r2   | -1 / -1 / -1 / -1                                                           | -19.2s / 10006                                | 120 / 165,928                       | 6                   |
| KILL     | r3   | -1 / -1 / -1 / -1                                                           | -19.8s / 10275                                | 126 / 165,971                       | 6                   |

## 관찰

1. **정확도**:
   - 12실행 모두 chunk_log 161,894행, 누락률·중복률·순서 오류율 0.0%, 트립 99.9%.
   - 오탐은 TERM r1만 8이고, 나머지 11실행은 7이다.
   - LATE는 200~202이고, gap watermark 줄과 같다. gap timeout 줄은 0이다.
   - DLQ 메시지·vehicle_hold·[infra]·[retry]·[conflict]·[commit] rejected·[rebalance] lost는 0이고, WARN/ERROR 줄은 없다. 끝 LAG 합은 0이다.
2. **중복 ([dedup] 줄 합)**: S0 0. OUT 7,890 · 8,026 · 7,960. TERM 8,030 · 8,026 · 7,914. KILL 4,503 · 4,966 · 4,641.
   - 각 인스턴스의 `/admin/stats` duplicatesSkipped는 그 인스턴스의 [dedup] 줄 수와 같다.
   - 다시 전달된 묶음은 파티션마다 연속한 오프셋 구간 하나에 몰려 있다. 개수는 1,027~1,801이고, 구간 길이는 개수보다 조금 길다 (사이에 빠진 오프셋이 있다).
3. **어느 파티션에서 중복이 났나**:
   - OUT: 6개 파티션 모두. 이벤트 뒤 v3-a에 남은 3개는 v3-a가, v3-b로 간 3개는 v3-b가 [dedup] 줄을 찍었다. 시각은 +5.4~+11.3s.
   - TERM: 6개 파티션 모두 v3-a가 찍었다. 원래 v3-a 것 3개와 v3-b에서 온 3개를 합친 것이다. 시각은 +1.8~+7.4s.
   - KILL: v3-b가 맡던 3개 파티션에서만 v3-a가 찍었다. 시각은 +44.7~+48.1s.
4. **리밸런스 로그**:
   - OUT: v3-b가 UP하고(+3.8~+4.5s) 1.4~2.4s 뒤(+5.2~+6.8s) 리밸런스가 일어났다.
     - v3-a의 6개 파티션이 모두 revoke됐고, `[reorder] drop queues`가 6줄(파티션당 41~86묶음) 찍혔다.
     - v3-a·v3-b가 3개씩 assigned됐다 (+5.39~+6.83s).
   - TERM: v3-b가 +0.06~+0.72s에 자기 3개 파티션을 revoke했다 (drop queues 3줄, 50~81묶음).
     - v3-a는 +1.57~+3.51s에 자기 3개를 revoke했고 (drop queues 3줄, 59~80묶음), +1.74~+3.52s에 6개를 모두 assigned받았다.
   - KILL: v3-b는 로그가 없다.
     - v3-a는 +44.38~+46.2s에 자기 3개 파티션을 revoke했다 (drop queues 0줄). +44.67s·+45.91s·+46.20s에 6개를 모두 assigned받았다.
     - session.timeout.ms는 45,000이다.
5. **파티션 멈춤 (b) 최장**:
   - S0 0.02~0.05s.
   - OUT 4.08 · 5.63 · 5.78s. 멈춤은 +4.78~+6.82s에 시작했다. v3-b로 간 파티션은 3.26~5.78s, v3-a에 남은 파티션은 2.38~3.48s다.
   - TERM 5.43 · 6.41 · 7.28s. v3-b에서 넘어온 파티션은 4.55~7.28s(시작 +0.06~+0.72s), v3-a 파티션은 2.15~2.66s다.
   - KILL 46.09 · 47.56 · 48.05s. v3-b가 맡던 3개 파티션이 이벤트 직후부터 45.74~48.05s 멈췄다. v3-a 파티션은 이벤트 −5~+120s 안 최장 간격이 0.01~0.03s다.
6. **전체 처리 멈춤 최장**: S0 0.02~0.03s, OUT 2.15~2.61s, TERM 2.12~2.34s, KILL 16.66~18.17s.
   - KILL은 +29.1~+30.5s에 시작했다. 10초 구간 처리량이 기동 기준 70s 구간에서 0이다.
   - KILL의 이벤트 뒤 processed_by: v3-b가 맡던 파티션은 v3-b 1~2행 뒤 v3-a로 이어진다.
7. **기동 → 마지막 처리**: S0 77.7 · 84.9 · 81.3s (중앙값 81.3). S0 중앙값 대비 OUT +6.9 · +16.8 · +15.4s, TERM +11.3 · +17.2 · +17.9s, KILL +25.7 · +30.6 · +30.0s.
8. **10초 구간 처리량**:
   - 이벤트 다음 구간(기동 기준 40s)이 OUT 8,596~12,553, TERM 13,398~19,295다. S0 같은 구간은 19,990~23,660이다.
   - 10초 구간 최대: OUT 22,514~25,716, S0 24,709~26,861.
9. **처리한 인스턴스 (processed_by별 행)**: S0 v3-a 80,187~80,686 / v3-b 81,208~81,707. OUT v3-b 50,830~51,951. TERM v3-b 26,724~27,703. KILL v3-b 26,444~27,712.
10. **stall·gap**:
    - `[reorder] stall`은 KILL r2 v3-a에서 1줄(+52.42s partition=0 2,510ms)이고, 나머지는 0이다.
    - 이벤트 뒤 30s 안 gap 포기 줄(합)은 S0 112~117, OUT 99~106, TERM 103~104, KILL 91~97이다.
11. **통계 고정**:
    - 기동 직전 reltuples는 12실행 모두 4개 테이블 -1이다.
    - autovacuum은 이벤트 16.0~22.5s 전(n_live 10,006~12,457)에 되돌렸다.
    - chunk_log seq 5초 표본당 최대는 6 또는 12다.
    - 처리 구간 idx_scan 증가는 S0 160,127~160,937, OUT 168,097~168,454, TERM 168,578~169,803, KILL 165,000~165,971이다.

## 해석

### 1. 어떤 리밸런스에서도 정확도는 그대로다

인스턴스를 늘리든, 정상 종료하든, 강제 종료하든 누락 0.0%, chunk_log 161,894행, 트립 99.9%, LATE 200~202로 기준(S0)과 같다(관찰 1). 반납하거나 쫓겨난 파티션은 커밋된 위치부터 다시 읽히고, 이미 처리한 묶음은 중복 제거가 걸러낸다. 재정렬 버퍼를 버려도 다시 읽은 데이터로 워터마크와 대기열이 다시 만들어지므로, 늦은 묶음의 판정도 달라지지 않았다.

### 2. 다시 읽는 양은 커밋이 막혀 있던 양이다

다시 전달된 묶음은 파티션마다 연속한 오프셋 구간 하나(1,027~1,801개)다(관찰 2). hybrid에서는 기다리는 묶음 뒤의 오프셋을 커밋할 수 없다. 그래서 정상 반납(commitNow)을 해도 "가장 오래 기다린 묶음" 이후는 새 주인이 다시 읽는다. 4b에서 본 "LAG − 미처리"(최대 약 1.1만, 파티션당 약 1.8천)와 같은 양이고, 재정렬을 하는 한 리밸런스 한 번의 비용이다. 중복 제거가 있어서 결과에는 영향이 없고, 다시 처리하는 시간만 든다.

### 3. eager 리밸런스는 남는 인스턴스까지 멈춘다

그룹은 range(eager) 프로토콜로 동작했다(조건). 그래서 OUT과 TERM에서 옮겨지지 않는 v3-a의 파티션까지 모두 반납되고, 재정렬 버퍼를 버렸다가 다시 읽었다(관찰 3·4). 그 결과는 이렇다.

- 중복이 6개 파티션 모두에서 나왔다(약 8천, KILL의 약 2배).
- 전체 처리가 2.1~2.6초 멈췄다(관찰 6).
- 끝나는 시간이 S0보다 7~18초 늘었다(관찰 7).
  CooperativeStickyAssignor만 쓰면 옮겨지는 파티션만 반납되므로 남는 인스턴스는 멈추지 않는다. 클라이언트가 이미 cooperative-sticky를 후보로 내고 있으나, range가 목록 앞에 있어서 선택되지 않았다.

### 4. 강제 종료는 session timeout만큼 그 파티션이 멈춘다

KILL에서는 죽은 인스턴스가 그룹을 떠난다고 알리지 못한다. 그래서 브로커가 session.timeout.ms(45초)를 기다린 뒤에야 재배정했다(+44.4~+46.2초, 관찰 4·5). 그동안 v3-a는 자기 파티션을 다 비우고 16~18초 동안 할 일이 없었다(관찰 6). 끝나는 시간은 S0보다 26~31초 늘었다.
session timeout을 줄이면 이 멈춤이 짧아진다. 대신 GC나 일시적 지연으로 살아 있는 컨슈머가 쫓겨날 위험이 커진다. 정상 종료(TERM)는 LeaveGroup을 보내므로 1초 안에 재배정된다. 그래서 운영에서는 배포·축소를 SIGTERM으로 하는 것이 전제다.

### 5. 남은 것

- 위 3·4의 설정 변경(cooperative-sticky, session timeout)은 측정하지 않았다.
- KILL r2의 stall 1줄(+52.4초, 2,510ms)은 재배정 직후 v3-a가 6개 파티션을 맡으며 한 파티션을 늦게 건드린 것으로 추정한다. 영향은 없었다.
- 실시간 부하 중(4b 조건) 리밸런스의 지연 영향은 재지 않았다.
