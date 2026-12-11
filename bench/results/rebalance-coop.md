# v3 리밸런스 4c 재측정: cooperative-sticky · session timeout 10s

컨슈머 설정을 cooperative-sticky, session.timeout 10s, heartbeat 3s로 바꾼 뒤 [rebalance.md](rebalance.md)(eager range, 45s)와 같은 방식·같은 조건으로 4c를 다시 쟀다. 이 문서는 관찰만 적는다.

## 조건

- 코드: 브랜치 `feat/v3-cooperative-rebalance`, HEAD `9ae31b5`.
  - `71a0397`: application.yml `spring.kafka.consumer.properties`에 아래 3개 값 추가 (`listener` 블록은 그대로).
  - `5372db8`: `OrderingStrategy.onRebalanceCompleted(retained)` 추가. `OffsetRebalanceListener.onPartitionsAssigned`가 `consumer.assignment()` − 새로 받은 파티션으로 부른다. `SequenceReorderBuffer`는 다룬 적 있는 파티션이면 stall-threshold와 상관없이 (now − lastTick)만큼 보정하고 `[reorder] rebalance partition= {ms}ms, gap timers shifted vehicles=`를 찍는다. 정지 보정(`shiftTimers`)은 gapSince와 `lastAdvanceMsByPartition`을 함께 민다(stall 경로 포함).
  - `9ae31b5`: `onChunk`에서 `compensateStall`을 `advanceWatermark`보다 먼저 부른다. `onRebalanceCompleted`는 lastTick이 있을 때만 put·보정한다.
- v3-event bootJar: 12-11 00:21 빌드. jar 안 `SequenceReorderBuffer.class`·`OffsetRebalanceListener.class`가 `build/classes`와 같은 해시이고, jar 안 application.yml에 새 값 3개와 `listener` 블록(concurrency 3, idle-event-interval 1s, poll-timeout 500ms)이 있다.
- 라이브러리 (bootJar 안): Spring Boot 3.5.7, spring-kafka 3.3.10, kafka-clients 3.9.1.
- 기계: rebalance.md와 같다 (Apple M5, 10코어, 16GiB. Docker VM CPU 10개·메모리 7.75GiB).
- 실행 시각: 회귀 2026-12-11 00:23~00:28, 12실행 00:28~00:56.

### 바뀐 설정과 실제 값 (앱 1개 기동 로그 `ConsumerConfig values` ×3, `bench/rebalance/raw-coop/prep/logs/boot-app.log`)

| 항목                          | rebalance.md (eager)                                                                                                        | 이번                                                                                         |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| partition.assignment.strategy | [RangeAssignor, CooperativeStickyAssignor] (기본)                                                                           | [org.apache.kafka.clients.consumer.CooperativeStickyAssignor]                                |
| 실제 프로토콜                 | `Successfully synced group … protocol='range'`                                                                              | `Successfully synced group … protocol='cooperative-sticky'` (기동 확인 3/3, OUT r1 v3-a 9/9) |
| session.timeout.ms            | 45000                                                                                                                       | 10000                                                                                        |
| heartbeat.interval.ms         | 3000                                                                                                                        | 3000                                                                                         |
| 그 밖                         | group.protocol classic, max.poll.interval.ms 300000, max.poll.records 500, group.instance.id null, enable.auto.commit false | 같다                                                                                         |

### 단위 테스트

`./gradlew :v3-event:test` 전체 50개 통과 (SequenceReorderBufferTest 23, FailureClassifierTest 9, VehicleQueueTest 8, ChunkHandlerTest 7, FaultInjectorTest 3). `SequenceReorderBufferTest`·`VehicleQueueTest`만 3번 더 돌려 3번 모두 31개 통과.

추가한 5개 ([SequenceReorderBufferTest](../../v3-event/src/test/java/com/fms/v3/domain/detection/ordering/SequenceReorderBufferTest.java), gap-timeout 200ms. #0 처리 뒤 #1 없이 #2(last = #0 + 1초) 대기):

| 테스트                                                                                  | stall-threshold | 확인 내용                                                                                                                                                                                                                                                | 결과 |
| --------------------------------------------------------------------------------------- | --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| p `hybrid_리밸런스로_멈춘_시간은_기준_미만이어도_gap_timeout에서_뺀다`                  | 600ms           | 100ms마다 car-2 묶음 3개(워터마크 전진) → 350ms 호출 없음 → `onRebalanceCompleted` → 바로 `onIdle`: #2 대기 유지. 이후 100ms마다 onIdle(최대 6번) → #2 처리, 처리된 onIdle 호출 시각 − 재개 시각 ≥ 200ms, 대기 0                                         | 통과 |
| q `hybrid_리밸런스_보정이_없으면_기준_미만_정지_뒤_첫_onIdle에서_포기한다` (p의 대조군) | 600ms           | p와 같은데 `onRebalanceCompleted` 없이 `onIdle` → #2 처리, 대기 0                                                                                                                                                                                        | 통과 |
| r `hybrid_정지_보정은_워터마크_전진_시각도_민다`                                        | 300ms           | car-2 묶음 3개 → 500ms 호출 없음 → `onIdle`: #2 대기 유지. 이후 onIdle(최대 6번) → #2 처리, 처리 시각 − 재개 ≥ 200ms                                                                                                                                     | 통과 |
| t `hybrid_정지_뒤_첫_호출이_워터마크를_전진시키면_재개_시각부터_gap_timeout을_센다`     | 300ms           | car-2 묶음 3개 → 500ms 호출 없음 → car-2 #3(last T0+5초, 워터마크 전진) → 100ms마다 onIdle(최대 10번) → #2 처리, 처리 시각 − 재개 200ms 이상 500ms 미만                                                                                                  | 통과 |
| s `리밸런스_완료는_모르는_파티션에_아무_일도_하지_않는다`                               | 300ms           | 파티션 0에 #2 대기 → 파티션 1(다룬 적 없음)로 `onRebalanceCompleted` → 파티션 0 그대로. 500ms 뒤 파티션 1에 car-9 #0(last T0+1초)·#2(last T0, 워터마크 전진 없음) → onIdle(파티션 1, 최대 6번) → #2 처리, 처리 시각 − #2 넣은 시각 200ms 이상 500ms 미만 | 통과 |

s는 `5372db8`(onRebalanceCompleted가 lastTick을 먼저 put, onChunk가 advanceWatermark를 먼저 부름)에서 실패했다(6번 안에 #2 미처리). 같은 테스트에서 `onRebalanceCompleted` 호출만 뺀 대조는 `5372db8`에서 통과했다. t·r은 이전 코드에서 돌려 보지 않았다(src/main을 되돌려야 한다).

### 리스너 콜백 확인 (읽기 + 로그)

- 코드: 빈 목록이면 `commitNow`는 `committable`이 빈 맵이라 바로 돌아가고, `onPartitionsReset`·`tracker.reset`은 반복할 것이 없다. `holdRegistry.clear()`는 캐시(차량 → 보류 여부) 전체를 비운다(다음 조회 때 DB에서 다시 읽는다). `onRebalanceCompleted`(9ae31b5)는 lastTick 없는 파티션은 건너뛴다.
- 로그 (OUT·TERM 확인 실행 `bench/rebalance/raw-coop/check/`, OUT 확인 실행 `raw-coop/check2/`, 12실행):
  - `Revoke previously assigned partitions`는 옮겨지는 파티션만 담아 불렸다. OUT에서 v3-a는 스레드마다 하나씩(p3·p4·p5) 반납했고 남는 p0·p1·p2는 반납하지 않았다. 빈 목록 revoke 호출은 없었다.
  - `Adding newly assigned partitions:`는 빈 목록으로도 불렸다. OUT에서 v3-a 스레드마다 2번(반납 직후 1라운드, 약 2초 뒤 2라운드), v3-b 스레드마다 처음 빈 목록 1번 뒤 2라운드에 파티션 하나씩.
  - `[reorder] drop queues`는 옮겨지는 파티션에만 찍혔다(OUT p3·p4·p5, TERM v3-b의 3개).
  - kafka-clients는 반납 전 `Updating assignment with … Revoked partitions (owned - assigned): [...]`를 찍는다(`app-X-assignment.log`).
- 확인 실행 경과:
  - check (HEAD `71a0397`, 보정 없음) OUT: 누락 0.1%, 오탐 19, 트립 99.8%, LATE 310. `[reorder] gap timeout` 108줄이 이벤트 뒤 +8.19~+8.78s에 v3-a 두 스레드에서 찍혔다: `ntainer#0-0` 60줄(p0, 그 스레드의 2라운드 할당 23:58:59.926 직후), `ntainer#0-1` 48줄(p1, 2라운드 할당 23:59:00.355 직후). stall 줄 0. LATE 파티션별 p0 94·p1 79 (eager OUT r1 33·31), p2~p5는 30·34·36·37로 eager OUT r1과 같다. p0 LATE 중 61, p1 LATE 중 49가 그 timeout 포기 번호다. TERM: 오탐 7, LATE 200, gap timeout 0.
  - check2 (HEAD `9ae31b5`) OUT: 누락 0.0%, 오탐 7, 트립 99.9%, LATE 201, gap timeout 0. `[reorder] rebalance` 6줄(p0·p1·p2 각 2번, 1,024~1,176ms, 차량 48~67). LATE는 전부 watermark 포기 번호다.

### 회귀 (`OUT_DIR=bench/hybrid-backlog/raw-coop REG_RUNS=1 B2_RUNS=1 bench/hybrid-backlog/run.sh`, 앱 설정은 application.yml 그대로 = listener 블록 동일)

분석: `RAW=bench/hybrid-backlog/raw-coop python3 bench/hybrid-backlog/analyze.py`.

| 실행            | 누락률 / 오탐 / 트립 | LATE | 포기 timeout / watermark | 최대 지연 ms (묶음) | p99 ms (chunk_log) | stall 줄 | [infra] | [dedup] |
| --------------- | -------------------- | ---- | ------------------------ | ------------------- | ------------------ | -------- | ------- | ------- |
| reg-hyb 이번 r1 | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,020 (car-007#37)  | 2,008              | 0        | 0       | 0       |
| hybrid.md r1    | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,225 (car-007#37)  | 2,009              | 0        | 0       | 0       |
| hybrid.md r2    | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,227 (car-007#37)  | 2,008              | 0        | 0       | 0       |
| hybrid.md r3    | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,218 (car-007#37)  | 2,007              | 0        | 0       | 0       |
| B2-hyb 이번 r1  | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 8,367 (car-091#4)   | 6,288              | 6        | 3       | 1       |
| stall.md r1     | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 12,217 (car-091#4)  | 10,155             | 6        | 3       | 2       |
| stall.md r2     | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 8,302 (car-091#4)   | 6,292              | 6        | 3       | 3       |
| stall.md r3     | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 7,621 (car-091#4)   | 5,598              | 6        | 3       | 3       |

| 이번       | 비교 대상    | timeout 포기 번호 | watermark 포기 번호 | LATE 번호 |
| ---------- | ------------ | ----------------- | ------------------- | --------- |
| reg-hyb r1 | hybrid.md r1 | 같다              | 같다                | 같다      |
| B2-hyb r1  | stall.md r1  | 같다              | 같다                | 같다      |

B2-hyb stall 줄과 그 뒤 timeout 포기:

| 실행                                                                  | stall 줄 (파티션 ms shifted)                                                              | shifted 합 | stall 줄 뒤 timeout 포기 | watermark 포기 |
| --------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- | ---------- | ------------------------ | -------------- |
| 이번 r1 (stop 00:26:33.771, start 00:26:39.146, healthy 00:26:44.817) | 00:26:40.288~.346: p4 5,386 2; p5 5,378 1; p3 5,404 0; p0 6,447 1; p1 6,565 2; p2 6,566 1 | 7          | 0                        | car-067#13     |
| hybrid-backlog.md r1                                                  | 11:48:16.480~.570: p0 5,394 1; p3 5,396 0; p2 6,481 1; p4 6,510 2; p1 6,738 2; p5 5,486 1 | 7          | 0                        | car-067#13     |
| stall.md r1 / r2 / r3                                                 | 6줄씩 (stall.md 표)                                                                       | 6 / 6 / 6  | 0 / 0 / 0                | car-067#13     |

- B2-hyb 이번 r1 앱 로그: DB가 멈춘 동안과 그 뒤 `[rebalance] lost`·`Lost previously assigned partitions`·`Revoke previously assigned partitions`·`Request joining group`·`[commit] rejected` 없음. 그룹 관련 줄은 기동 때 합류(00:26:17.873 synced, 할당 p0·p3 / p1·p4 / p2·p5)와 종료 때 반납·LeaveGroup(00:27:49)뿐이다. hybrid-backlog.md r1(eager)도 같다(할당 p0·p1 / p2·p3 / p4·p5).

### 실행 1회 = `OUT_DIR=bench/rebalance/raw-coop bench/rebalance/run.sh {S0|OUT|TERM|KILL} {회차}`

rebalance.md "실행 1회"와 같다(reset·통계 고정 → v5000 쌓기 → 기동 → verify `--await-timeout=900 --await-poll=5000`, n_live ≥ 10,000에서 autovacuum 되돌림, n_live > 50,000에서 이벤트, 시나리오 S0·OUT·TERM·KILL, v3-a 8083 / v3-b 8084, c3). 순서도 같다: `OUT_DIR=bench/rebalance/raw-coop bench/rebalance/sweep.sh` (r1: S0 OUT TERM KILL → r2 → r3).

스크립트 변경:

- `bench/rebalance/run.sh`: 결과 위치 `OUT_DIR`(저장소 루트 기준, 기본 `bench/rebalance/raw`). 앱 로그의 `Updating assignment with` 블록을 `app-X-assignment.log`로 저장 (확인 실행 전에 넣었다).
- `bench/rebalance/analyze.py`: 입력 `RAW`(이미 있었다). `[reorder] rebalance` 줄 표 추가(앱 로그 `logs/app-X.log`에서 읽는다).
- `bench/rebalance/compare.py` (새): eager ↔ coop 나란히 비교 표.
- `bench/hybrid-backlog/run.sh`·`analyze.py`: `OUT_DIR`·`REG_RUNS`·`B2_RUNS`, `RAW`.

멈춤 조건(await timeout, 결과 행 없음, 살아 있어야 할 앱이 죽음)은 12실행 모두 해당 없음.

## 정의

[rebalance.md 정의](rebalance.md#정의)와 같다. 비교 표(`compare.py`)에서:

- 재전달 파티션 수 = `[dedup]` 줄에 나온 파티션 수(인스턴스 구분 없음).
- 재배정 시각 = 이벤트 뒤 0~120s 안 비어 있지 않은 `Adding newly assigned partitions` 줄의 처음~마지막(이벤트 기준 s).
- 끝나는 시간 S0 대비 = 기동 → 마지막 처리 − 같은 쪽 S0 3회 중앙값 (eager 81.3s, coop 86.3s).
- drop queues = `[reorder] drop queues` 줄 수(인스턴스 합)와 그 파티션.

## eager ↔ cooperative 비교 (`python3 bench/rebalance/compare.py`)

S0 중앙값: eager 81.3s, coop 86.3s

### [dedup] 줄 합 / 재전달 파티션 수

| 시나리오 | eager (range, 45s) r1 · r2 · r3   | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | --------------------------------- | ------------------------------------------- |
| S0       | 0 / 0 · 0 / 0 · 0 / 0             | 0 / 0 · 0 / 0 · 0 / 0                       |
| OUT      | 7,890 / 6 · 8,026 / 6 · 7,960 / 6 | 3,545 / 5 · 3,637 / 6 · 3,641 / 6           |
| TERM     | 8,030 / 6 · 8,026 / 6 · 7,914 / 6 | 4,157 / 6 · 3,769 / 5 · 3,850 / 5           |
| KILL     | 4,503 / 3 · 4,966 / 3 · 4,641 / 3 | 5,181 / 6 · 4,986 / 6 · 5,114 / 5           |

### 파티션 최장 멈춤 s

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | 0.05 · 0.02 · 0.04              | 0.07 · 0.05 · 0.02                          |
| OUT      | 4.08 · 5.63 · 5.78              | 6.66 · 6.60 · 6.78                          |
| TERM     | 5.43 · 6.41 · 7.28              | 9.42 · 8.43 · 8.45                          |
| KILL     | 46.09 · 47.56 · 48.05           | 18.88 · 20.51 · 20.15                       |

### 전체 처리 최장 멈춤 s

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | 0.03 · 0.02 · 0.03              | 0.04 · 0.02 · 0.02                          |
| OUT      | 2.39 · 2.15 · 2.61              | 3.98 · 1.09 · 2.15                          |
| TERM     | 2.34 · 2.15 · 2.12              | 0.62 · 0.52 · 0.52                          |
| KILL     | 16.66 · 16.85 · 18.17           | 0.61 · 0.28 · 0.02                          |

### 재배정 시각 (이벤트 기준 s)

| 시나리오 | eager (range, 45s) r1 · r2 · r3         | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | --------------------------------------- | ------------------------------------------- |
| S0       | – · – · –                               | – · – · –                                   |
| OUT      | +5.4~+5.4 · +6.7~+6.7 · +6.8~+6.8       | +9.4~+9.4 · +9.9~+9.9 · +12.7~+12.7         |
| TERM     | +1.7~+1.7 · +3.5~+3.5 · +3.4~+3.4       | +3.0~+3.4 · +3.2~+3.8 · +2.3~+2.6           |
| KILL     | +44.7~+44.7 · +45.9~+45.9 · +46.2~+46.2 | +12.3~+12.8 · +13.9~+14.7 · +13.6~+14.1     |

### 기동 → 마지막 처리 s

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | 77.7 · 84.9 · 81.3              | 81.0 · 90.4 · 86.3                          |
| OUT      | 88.1 · 98.0 · 96.6              | 93.9 · 99.1 · 101.8                         |
| TERM     | 92.6 · 98.4 · 99.2              | 97.1 · 99.4 · 105.6                         |
| KILL     | 107.0 · 111.9 · 111.2           | 97.3 · 100.7 · 102.0                        |

### S0 중앙값 대비 s

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | -3.5 · +3.6 · +0.0              | -5.3 · +4.1 · +0.0                          |
| OUT      | +6.9 · +16.8 · +15.4            | +7.6 · +12.8 · +15.5                        |
| TERM     | +11.3 · +17.2 · +17.9           | +10.9 · +13.1 · +19.3                       |
| KILL     | +25.7 · +30.6 · +30.0           | +11.0 · +14.4 · +15.7                       |

### drop queues 줄 (파티션)

| 시나리오 | eager (range, 45s) r1 · r2 · r3                        | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------------------------------ | ------------------------------------------- |
| S0       | 0 · 0 · 0                                              | 0 · 0 · 0                                   |
| OUT      | 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) | 3 (p3,4,5) · 3 (p3,4,5) · 3 (p3,4,5)        |
| TERM     | 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) | 3 (p0,3,5) · 3 (p1,3,5) · 3 (p0,3,4)        |
| KILL     | 0 · 0 · 0                                              | 0 · 0 · 0                                   |

### 누락/중복/순서 · 오탐 · 트립

| 시나리오 | eager (range, 45s) r1 · r2 · r3                                                      | coop (cooperative-sticky, 10s) r1 · r2 · r3                                          |
| -------- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------ |
| S0       | 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% | 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% |
| OUT      | 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% | 0.0%/0.0%/0.0% · 8 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% |
| TERM     | 0.0%/0.0%/0.0% · 8 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% | 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% |
| KILL     | 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% | 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% · 0.0%/0.0%/0.0% · 7 · 99.9% |

### LATE

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | 200 · 202 · 200                 | 200 · 200 · 200                             |
| OUT      | 201 · 200 · 200                 | 202 · 200 · 201                             |
| TERM     | 201 · 200 · 200                 | 200 · 200 · 200                             |
| KILL     | 200 · 200 · 200                 | 200 · 200 · 200                             |

### gap timeout 줄

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | 0 · 0 · 0                       | 0 · 0 · 0                                   |
| OUT      | 0 · 0 · 0                       | 0 · 0 · 0                                   |
| TERM     | 0 · 0 · 0                       | 0 · 0 · 0                                   |
| KILL     | 0 · 0 · 0                       | 0 · 0 · 0                                   |

### [reorder] rebalance 줄

| 시나리오 | eager (range, 45s) r1 · r2 · r3 | coop (cooperative-sticky, 10s) r1 · r2 · r3 |
| -------- | ------------------------------- | ------------------------------------------- |
| S0       | 0 · 0 · 0                       | 0 · 0 · 0                                   |
| OUT      | 0 · 0 · 0                       | 6 · 6 · 6                                   |
| TERM     | 0 · 0 · 0                       | 3 · 3 · 3                                   |
| KILL     | 0 · 0 · 0                       | 3 · 3 · 3                                   |

## 결과 (`RAW=bench/rebalance/raw-coop python3 bench/rebalance/analyze.py`)

## 시나리오별 요약 (3회 나란히, S0 대비)

| 시나리오 | 회차 수 | chunk_log 행                | 누락/중복/순서 오류                              | 오탐/트립                   | LATE            | [dedup] 줄 합      | 기동 → 마지막 처리 s | S0 중앙값(86.3s) 대비 s | 전체 처리 멈춤 최장 s (이벤트 −10~+120s) | 파티션 멈춤 (b) 최장 s | drop queues 줄 | gap timeout 줄 |
| -------- | ------- | --------------------------- | ------------------------------------------------ | --------------------------- | --------------- | ------------------ | -------------------- | ----------------------- | ---------------------------------------- | ---------------------- | -------------- | -------------- |
| S0       | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 200 | 0 · 0 · 0          | 81.0 · 90.4 · 86.3   | -5.3 · +4.1 · +0.0      | 0.04 · 0.02 · 0.02                       | 0.07 · 0.05 · 0.02     | 0 · 0 · 0      | 0 · 0 · 0      |
| OUT      | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 8/99.9% · 7/99.9% · 7/99.9% | 202 · 200 · 201 | 3545 · 3637 · 3641 | 93.9 · 99.1 · 101.8  | +7.6 · +12.8 · +15.5    | 3.98 · 1.09 · 2.15                       | 6.66 · 6.60 · 6.78     | 3 · 3 · 3      | 0 · 0 · 0      |
| TERM     | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 200 | 4157 · 3769 · 3850 | 97.1 · 99.4 · 105.6  | +10.9 · +13.1 · +19.3   | 0.62 · 0.52 · 0.52                       | 9.42 · 8.43 · 8.45     | 3 · 3 · 3      | 0 · 0 · 0      |
| KILL     | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 200 | 5181 · 4986 · 5114 | 97.3 · 100.7 · 102.0 | +11.0 · +14.4 · +15.7   | 0.61 · 0.28 · 0.02                       | 18.88 · 20.51 · 20.15  | 0 · 0 · 0      | 0 · 0 · 0      |

## 실행별: 정확도·상태·포기

| 시나리오 | 회차 | chunk_log 행 | = 161,894 | 누락 / 중복 / 순서 오류 | 오탐 / P / R / 트립         | status                             | gap timeout 줄 | gap watermark 줄 | processed_by별 행         |
| -------- | ---- | ------------ | --------- | ----------------------- | --------------------------- | ---------------------------------- | -------------- | ---------------- | ------------------------- |
| S0       | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 80,640, v3-b 81,254  |
| S0       | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 81,707, v3-b 80,187  |
| S0       | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 81,753, v3-b 80,141  |
| OUT      | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 8 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161692, 'LATE': 202} | 0              | 202              | v3-a 114,554, v3-b 47,340 |
| OUT      | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 113,905, v3-b 47,989 |
| OUT      | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161693, 'LATE': 201} | 0              | 201              | v3-a 114,849, v3-b 47,045 |
| TERM     | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,203, v3-b 26,691 |
| TERM     | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 132,722, v3-b 29,172 |
| TERM     | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 134,276, v3-b 27,618 |
| KILL     | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,073, v3-b 26,821 |
| KILL     | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 134,820, v3-b 27,074 |
| KILL     | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 134,899, v3-b 26,995 |

## 실행별: 중복

| 시나리오 | 회차 | [dedup] 줄 (인스턴스별) | 합   | duplicatesSkipped (/admin/stats, 끝날 때 살아 있는 인스턴스) | [dedup] 줄 시각 (이벤트 기준 s) | 재전달 묶음 위치 (인스턴스 파티션 개수 (오프셋))                                                                                                                                                                                               |
| -------- | ---- | ----------------------- | ---- | ------------------------------------------------------------ | ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                                                                                                                              |
| S0       | r2   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                                                                                                                              |
| S0       | r3   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                                                                                                                              |
| OUT      | r1   | a 6 / b 3539            | 3545 | a 6, b 3539                                                  | +7.4 ~ +12.5                    | a p0 3개 (2540210~2540210, 범위 1); a p2 3개 (2489911~2489911, 범위 1); b p3 1,290개 (2491295~2492652, 범위 1,358); b p4 1,086개 (2364294~2365454, 범위 1,161); b p5 1,163개 (2402751~2403981, 범위 1,231)                                     |
| OUT      | r2   | a 5 / b 3632            | 3637 | a 5, b 3632                                                  | +9.2 ~ +13.2                    | a p0 1개 (2651505~2651505, 범위 1); a p1 2개 (2541098~2541098, 범위 1); a p2 2개 (2599881~2599881, 범위 1); b p3 1,271개 (2602582~2603913, 범위 1,332); b p4 1,037개 (2468614~2469723, 범위 1,110); b p5 1,324개 (2506507~2507915, 범위 1,409) |
| OUT      | r3   | a 9 / b 3632            | 3641 | a 9, b 3632                                                  | +10.3 ~ +15.7                   | a p0 3개 (2762573~2762573, 범위 1); a p1 2개 (2647963~2647963, 범위 1); a p2 4개 (2709499~2709499, 범위 1); b p3 1,328개 (2714308~2715703, 범위 1,396); b p4 1,082개 (2572867~2574010, 범위 1,144); b p5 1,222개 (2611575~2612859, 범위 1,285) |
| TERM     | r1   | a 4157 / b 0            | 4157 | a 4157                                                       | +3.0 ~ +9.5                     | a p0 1,452개 (2564933~2566464, 범위 1,532); a p1 1개 (2460334~2460334, 범위 1); a p2 1개 (2517167~2517167, 범위 1); a p3 1,566개 (2516918~2518564, 범위 1,647); a p4 1개 (2391070~2391070, 범위 1); a p5 1,136개 (2426868~2428058, 범위 1,191) |
| TERM     | r2   | a 3769 / b 0            | 3769 | a 3769                                                       | +3.5 ~ +9.2                     | a p0 1개 (2679568~2679568, 범위 1); a p1 1,277개 (2565286~2566634, 범위 1,349); a p3 1,383개 (2629373~2630830, 범위 1,458); a p4 1개 (2495427~2495427, 범위 1); a p5 1,107개 (2532133~2533288, 범위 1,156)                                     |
| TERM     | r3   | a 3850 / b 0            | 3850 | a 3850                                                       | +2.5 ~ +9.0                     | a p0 1,422개 (2787536~2789042, 범위 1,507); a p2 1개 (2735777~2735777, 범위 1); a p3 1,296개 (2740425~2741795, 범위 1,371); a p4 1,130개 (2597112~2598317, 범위 1,206); a p5 1개 (2637795~2637795, 범위 1)                                     |
| KILL     | r1   | a 5181 / b 0            | 5181 | a 5181                                                       | +12.4 ~ +18.9                   | a p0 1,684개 (2592522~2594289, 범위 1,768); a p1 1개 (2493218~2493218, 범위 1); a p2 1,621개 (2541718~2543386, 범위 1,669); a p3 1개 (2553602~2553602, 범위 1); a p4 1,873개 (2413675~2415610, 범위 1,936); a p5 1개 (2461566~2461566, 범위 1) |
| KILL     | r2   | a 4986 / b 0            | 4986 | a 4986                                                       | +14.0 ~ +20.5                   | a p0 1,632개 (2703852~2705564, 범위 1,713); a p1 1개 (2600016~2600016, 범위 1); a p2 1,697개 (2651186~2652931, 범위 1,746); a p3 1개 (2665681~2665681, 범위 1); a p4 1,654개 (2518157~2519880, 범위 1,724); a p5 1개 (2566550~2566550, 범위 1) |
| KILL     | r3   | a 5114 / b 0            | 5114 | a 5114                                                       | +13.6 ~ +20.1                   | a p0 1,748개 (2814794~2816625, 범위 1,832); a p2 1개 (2769493~2769493, 범위 1); a p3 1,664개 (2767711~2769455, 범위 1,745); a p4 1,700개 (2622385~2624155, 범위 1,771); a p5 1개 (2669797~2669797, 범위 1)                                     |

## 실행별: 이벤트·리밸런스 타임라인 (이벤트 기준 s)

### S0 r1

- 이벤트: 기동 35.8s 뒤, n_live 52384, 이벤트 시각까지 processed_at 행 53,654.
- app-a: +54.56 revoke telemetry-3; +54.56 revoke telemetry-4; +54.56 revoke telemetry-1; +54.56 [rebalance] revoked [telemetry-3]; +54.56 [rebalance] revoked [telemetry-1]; +54.56 [rebalance] revoked [telemetry-4]
- app-b: +54.56 revoke telemetry-0; +54.56 revoke telemetry-2; +54.56 revoke telemetry-5; +54.56 [rebalance] revoked [telemetry-0]; +54.56 [rebalance] revoked [telemetry-5]; +54.56 [rebalance] revoked [telemetry-2]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +34.32) | v3-b → v3-b       | v3-b 18,820                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +6.98)  | v3-a → v3-a       | v3-a 17,861                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +6.97)  | v3-b → v3-b       | v3-b 18,351                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.07 (시작 +6.98)  | v3-a → v3-a       | v3-a 18,963                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.06 (시작 +6.99)  | v3-a → v3-a       | v3-a 17,068                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.06 (시작 +6.97)  | v3-b → v3-b       | v3-b 17,177                 |

### S0 r2

- 이벤트: 기동 37.6s 뒤, n_live 53391, 이벤트 시각까지 processed_at 행 54,046.
- app-a: +64.72 revoke telemetry-0; +64.72 revoke telemetry-4; +64.72 revoke telemetry-3; +64.72 [rebalance] revoked [telemetry-3]; +64.72 [rebalance] revoked [telemetry-0]; +64.72 [rebalance] revoked [telemetry-4]
- app-b: +64.72 revoke telemetry-5; +64.72 revoke telemetry-2; +64.72 revoke telemetry-1; +64.72 [rebalance] revoked [telemetry-5]; +64.72 [rebalance] revoked [telemetry-1]; +64.72 [rebalance] revoked [telemetry-2]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.03 (시작 +15.82) | v3-a → v3-a       | v3-a 18,828                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +21.67) | v3-b → v3-b       | v3-b 17,734                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +21.68) | v3-b → v3-b       | v3-b 18,373                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +21.67) | v3-a → v3-a       | v3-a 18,862                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +21.67) | v3-a → v3-a       | v3-a 17,014                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +21.67) | v3-b → v3-b       | v3-b 17,037                 |

### S0 r3

- 이벤트: 기동 37.0s 뒤, n_live 54235, 이벤트 시각까지 processed_at 행 54,719.
- app-a: +58.86 revoke telemetry-0; +58.86 revoke telemetry-3; +58.86 revoke telemetry-5; +58.86 [rebalance] revoked [telemetry-0]; +58.86 [rebalance] revoked [telemetry-3]; +58.86 [rebalance] revoked [telemetry-5]
- app-b: +58.86 revoke telemetry-4; +58.86 revoke telemetry-2; +58.86 revoke telemetry-1; +58.87 [rebalance] revoked [telemetry-4]; +58.87 [rebalance] revoked [telemetry-2]; +58.87 [rebalance] revoked [telemetry-1]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +15.30) | v3-a → v3-a       | v3-a 18,633                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.02 (시작 +15.30) | v3-b → v3-b       | v3-b 17,590                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.02 (시작 +15.31) | v3-b → v3-b       | v3-b 18,187                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +14.85) | v3-a → v3-a       | v3-a 18,760                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.02 (시작 +15.30) | v3-b → v3-b       | v3-b 16,896                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.02 (시작 +15.31) | v3-a → v3-a       | v3-a 17,109                 |

### OUT r1

- 이벤트: 기동 40.5s 뒤, n_live 52012, 이벤트 시각까지 processed_at 행 53,490. event_app_up_b +3.99s (ok)
- app-a: -3.54 stall partition=3 3979ms; -3.54 stall partition=4 3980ms; -3.53 stall partition=5 3980ms; -3.48 stall partition=0 4601ms; -3.41 stall partition=2 4631ms; -3.21 stall partition=1 4732ms; +7.29 revoke telemetry-4; +7.30 drop queues partition=4 chunks=77; +7.30 [rebalance] revoked [telemetry-4]; +7.30 assigned ; +7.38 revoke telemetry-5; +7.38 drop queues partition=5 chunks=69; +7.38 [rebalance] revoked [telemetry-5]; +7.38 assigned ; +7.40 revoke telemetry-3; +7.41 drop queues partition=3 chunks=69; +7.41 [rebalance] revoked [telemetry-3]; +7.41 assigned ; +9.43 assigned ; +9.53 assigned ; +9.54 assigned ; +62.35 revoke telemetry-0; +62.35 revoke telemetry-2; +62.35 revoke telemetry-1; +62.35 [rebalance] revoked [telemetry-0]; +62.35 [rebalance] revoked [telemetry-2]; +62.35 [rebalance] revoked [telemetry-1]
- app-b: +6.22 assigned ; +6.22 assigned ; +6.22 assigned ; +9.44 assigned telemetry-5; +9.44 assigned telemetry-4; +9.44 assigned telemetry-3; +62.35 revoke telemetry-4; +62.35 revoke telemetry-5; +62.35 revoke telemetry-3; +62.35 [rebalance] revoked [telemetry-4]; +62.35 [rebalance] revoked [telemetry-5]; +62.35 [rebalance] revoked [telemetry-3]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 3.19 (시작 +6.36) | v3-a → v3-a       | v3-a 19,083                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 4.01 (시작 +5.43) | v3-a → v3-a       | v3-a 18,208                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 3.23 (시작 +6.32) | v3-a → v3-a       | v3-a 18,776                 |
| 3      | 1.47 (-0.50 → +0.98)     | v3-a → v3-a       | 6.66 (시작 +5.85) | v3-a → v3-b       | v3-a 1,658, v3-b 17,021     |
| 4      | 1.57 (-0.19 → +1.37)     | v3-a → v3-a       | 5.97 (시작 +6.21) | v3-a → v3-b       | v3-a 1,649, v3-b 15,159     |
| 5      | 1.57 (-0.32 → +1.24)     | v3-a → v3-a       | 6.12 (시작 +6.12) | v3-a → v3-b       | v3-a 1,690, v3-b 15,160     |

### OUT r2

- 이벤트: 기동 39.6s 뒤, n_live 51093, 이벤트 시각까지 processed_at 행 52,724. event_app_up_b +4.70s (ok)
- app-a: +7.49 revoke telemetry-4; +7.49 drop queues partition=4 chunks=74; +7.49 [rebalance] revoked [telemetry-4]; +7.49 assigned ; +7.59 revoke telemetry-5; +7.59 drop queues partition=5 chunks=86; +7.59 [rebalance] revoked [telemetry-5]; +7.59 assigned ; +7.88 revoke telemetry-3; +7.88 drop queues partition=3 chunks=63; +7.88 [rebalance] revoked [telemetry-3]; +7.88 assigned ; +9.94 assigned ; +10.25 assigned ; +10.68 assigned ; +70.43 revoke telemetry-0; +70.43 revoke telemetry-2; +70.43 revoke telemetry-1; +70.43 [rebalance] revoked [telemetry-0]; +70.43 [rebalance] revoked [telemetry-2]; +70.43 [rebalance] revoked [telemetry-1]
- app-b: +6.86 assigned ; +6.86 assigned ; +6.86 assigned ; +9.95 assigned telemetry-3; +9.95 assigned telemetry-4; +9.95 assigned telemetry-5; +70.43 revoke telemetry-5; +70.43 revoke telemetry-3; +70.43 revoke telemetry-4; +70.43 [rebalance] revoked [telemetry-5]; +70.43 [rebalance] revoked [telemetry-3]; +70.43 [rebalance] revoked [telemetry-4]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 1.23 (-1.10 → +0.13)     | v3-a → v3-a       | 1.39 (시작 +6.49) | v3-a → v3-a       | v3-a 19,386                 |
| 1      | 1.36 (-1.20 → +0.16)     | v3-a → v3-a       | 2.10 (시작 +8.17) | v3-a → v3-a       | v3-a 18,297                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.11 (시작 +8.58) | v3-a → v3-a       | v3-a 18,959                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 6.26 (시작 +6.86) | v3-a → v3-b       | v3-a 1,526, v3-b 17,218     |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 5.44 (시작 +7.15) | v3-a → v3-b       | v3-a 1,784, v3-b 15,116     |
| 5      | 2.39 (-0.01 → +2.39)     | v3-a → v3-a       | 6.60 (시작 +6.57) | v3-a → v3-b       | v3-a 1,229, v3-b 15,655     |

### OUT r3

- 이벤트: 기동 40.5s 뒤, n_live 51632, 이벤트 시각까지 processed_at 행 53,233. event_app_up_b +5.23s (ok)
- app-a: +9.96 revoke telemetry-3; +9.96 drop queues partition=3 chunks=69; +9.96 [rebalance] revoked [telemetry-3]; +9.96 assigned ; +10.29 revoke telemetry-5; +10.29 drop queues partition=5 chunks=65; +10.29 [rebalance] revoked [telemetry-5]; +10.29 assigned ; +10.50 revoke telemetry-4; +10.50 drop queues partition=4 chunks=63; +10.50 [rebalance] revoked [telemetry-4]; +10.50 assigned ; +12.65 assigned ; +13.19 assigned ; +13.49 assigned ; +70.23 revoke telemetry-0; +70.23 revoke telemetry-1; +70.23 revoke telemetry-2; +70.23 [rebalance] revoked [telemetry-0]; +70.23 [rebalance] revoked [telemetry-1]; +70.23 [rebalance] revoked [telemetry-2]
- app-b: +9.38 assigned ; +9.38 assigned ; +9.38 assigned ; +12.66 assigned telemetry-5; +12.66 assigned telemetry-4; +12.66 assigned telemetry-3; +70.23 revoke telemetry-4; +70.23 revoke telemetry-3; +70.23 revoke telemetry-5; +70.23 [rebalance] revoked [telemetry-4]; +70.23 [rebalance] revoked [telemetry-5]; +70.23 [rebalance] revoked [telemetry-3]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 3.22 (시작 +9.98)  | v3-a → v3-a       | v3-a 19,264                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.15 (시작 +10.52) | v3-a → v3-a       | v3-a 18,255                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 4.28 (시작 +9.23)  | v3-a → v3-a       | v3-a 18,800                 |
| 3      | 2.36 (-0.20 → +2.16)     | v3-a → v3-a       | 6.78 (시작 +8.91)  | v3-a → v3-b       | v3-a 1,780, v3-b 16,898     |
| 4      | 2.36 (-0.07 → +2.29)     | v3-a → v3-a       | 5.74 (시작 +9.44)  | v3-a → v3-b       | v3-a 1,766, v3-b 15,046     |
| 5      | 2.22 (-0.26 → +1.96)     | v3-a → v3-a       | 6.71 (시작 +8.67)  | v3-a → v3-b       | v3-a 1,751, v3-b 15,101     |

### TERM r1

- 이벤트: 기동 35.1s 뒤, n_live 50874, 이벤트 시각까지 processed_at 행 52,683. event_signal TERM pid=46988; event_b_exited +0.44s
- app-a: +3.00 assigned telemetry-3; +3.21 assigned telemetry-0; +3.42 assigned telemetry-5; +74.53 revoke telemetry-2, telemetry-3; +74.53 revoke telemetry-4, telemetry-5; +74.53 revoke telemetry-0, telemetry-1; +74.53 [rebalance] revoked [telemetry-2, telemetry-3]; +74.53 [rebalance] revoked [telemetry-4, telemetry-5]; +74.53 [rebalance] revoked [telemetry-0, telemetry-1]
- app-b: +0.08 revoke telemetry-3; +0.08 drop queues partition=3 chunks=82; +0.08 [rebalance] revoked [telemetry-3]; +0.18 revoke telemetry-5; +0.18 drop queues partition=5 chunks=56; +0.18 [rebalance] revoked [telemetry-5]; +0.28 revoke telemetry-0; +0.28 drop queues partition=0 chunks=81; +0.28 [rebalance] revoked [telemetry-0]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.06 (시작 +0.28)  | v3-b → v3-a       | v3-a 18,901, v3-b 132       |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.57 (시작 +27.04) | v3-a → v3-a       | v3-a 17,938                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.50 (시작 +26.90) | v3-a → v3-a       | v3-a 18,601                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 9.42 (시작 +0.07)  | v3-b → v3-a       | v3-a 18,988, v3-b 30        |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.25 (시작 +37.80) | v3-a → v3-a       | v3-a 17,369                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.35 (시작 +0.18)  | v3-b → v3-a       | v3-a 17,173, v3-b 79        |

### TERM r2

- 이벤트: 기동 37.9s 뒤, n_live 54507, 이벤트 시각까지 processed_at 행 56,262. event_signal TERM pid=50024; event_b_exited +1.07s
- app-a: +3.22 assigned telemetry-3; +3.46 assigned telemetry-5; +3.80 assigned telemetry-1; +74.42 revoke telemetry-2, telemetry-3; +74.42 revoke telemetry-4, telemetry-5; +74.42 revoke telemetry-0, telemetry-1; +74.42 [rebalance] revoked [telemetry-4, telemetry-5]; +74.42 [rebalance] revoked [telemetry-0, telemetry-1]; +74.42 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: +0.71 revoke telemetry-3; +0.71 drop queues partition=3 chunks=76; +0.71 [rebalance] revoked [telemetry-3]; +0.92 revoke telemetry-1; +0.92 drop queues partition=1 chunks=73; +0.92 [rebalance] revoked [telemetry-1]; +0.94 revoke telemetry-5; +0.94 drop queues partition=5 chunks=50; +0.94 [rebalance] revoked [telemetry-5]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.48 (시작 +49.90) | v3-a → v3-a       | v3-a 18,456                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.30 (시작 +0.92)  | v3-b → v3-a       | v3-a 16,985, v3-b 326       |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.32 (시작 +28.79) | v3-a → v3-a       | v3-a 18,031                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.43 (시작 +0.71)  | v3-b → v3-a       | v3-a 18,180, v3-b 250       |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.44 (시작 +17.42) | v3-a → v3-a       | v3-a 16,716                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 7.65 (시작 +0.94)  | v3-b → v3-a       | v3-a 16,349, v3-b 339       |

### TERM r3

- 이벤트: 기동 39.3s 뒤, n_live 52649, 이벤트 시각까지 processed_at 행 53,776. event_signal TERM pid=52852; event_b_exited +0.76s
- app-a: +2.30 assigned telemetry-0; +2.50 assigned telemetry-3; +2.63 assigned telemetry-4; +78.44 revoke telemetry-0, telemetry-1; +78.44 revoke telemetry-4, telemetry-5; +78.44 revoke telemetry-2, telemetry-3; +78.44 [rebalance] revoked [telemetry-0, telemetry-1]; +78.44 [rebalance] revoked [telemetry-4, telemetry-5]; +78.44 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: +0.40 revoke telemetry-3; +0.40 drop queues partition=3 chunks=76; +0.40 [rebalance] revoked [telemetry-3]; +0.53 revoke telemetry-0; +0.53 drop queues partition=0 chunks=86; +0.53 [rebalance] revoked [telemetry-0]; +0.60 revoke telemetry-4; +0.60 drop queues partition=4 chunks=77; +0.60 [rebalance] revoked [telemetry-4]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.45 (시작 +0.52)  | v3-b → v3-a       | v3-a 18,600, v3-b 200       |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.51 (시작 +43.07) | v3-a → v3-a       | v3-a 17,813                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.71 (시작 +38.18) | v3-a → v3-a       | v3-a 18,427                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 7.73 (시작 +0.40)  | v3-b → v3-a       | v3-a 18,679, v3-b 157       |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 7.53 (시작 +0.60)  | v3-b → v3-a       | v3-a 16,810, v3-b 241       |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.47 (시작 +43.24) | v3-a → v3-a       | v3-a 17,191                 |

### KILL r1

- 이벤트: 기동 35.6s 뒤, n_live 51635, 이벤트 시각까지 processed_at 행 53,361. event_signal KILL pid=47716; event_b_exited +0.13s
- app-a: +12.34 assigned telemetry-2; +12.61 assigned telemetry-4; +12.80 assigned telemetry-0; +69.93 revoke telemetry-0, telemetry-1; +69.93 revoke telemetry-4, telemetry-5; +69.93 revoke telemetry-2, telemetry-3; +69.93 [rebalance] revoked [telemetry-0, telemetry-1]; +69.93 [rebalance] revoked [telemetry-4, telemetry-5]; +69.93 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.88 (시작 +0.00) | v3-b → v3-a       | v3-a 18,863, v3-b 2         |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.02 (시작 +34.52) | v3-a → v3-a       | v3-a 17,847                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.69 (시작 +0.00) | v3-b → v3-a       | v3-a 18,420, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.91 (시작 +34.47) | v3-a → v3-a       | v3-a 19,050                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.83 (시작 +0.00) | v3-b → v3-a       | v3-a 17,104, v3-b 2         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.68 (시작 +31.53) | v3-a → v3-a       | v3-a 17,243                 |

### KILL r2

- 이벤트: 기동 36.7s 뒤, n_live 51476, 이벤트 시각까지 processed_at 행 53,917. event_signal KILL pid=50737; event_b_exited +0.13s
- app-a: +13.94 assigned telemetry-0; +14.46 assigned telemetry-2; +14.71 assigned telemetry-4; +74.84 revoke telemetry-4, telemetry-5; +74.84 revoke telemetry-0, telemetry-1; +74.84 revoke telemetry-2, telemetry-3; +74.84 [rebalance] revoked [telemetry-4, telemetry-5]; +74.84 [rebalance] revoked [telemetry-0, telemetry-1]; +74.84 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 19.72 (시작 +0.00) | v3-b → v3-a       | v3-a 18,721, v3-b 3         |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.18 (시작 +27.94) | v3-a → v3-a       | v3-a 17,718                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 20.44 (시작 +0.00) | v3-b → v3-a       | v3-a 18,344, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.00 (시작 +36.73) | v3-a → v3-a       | v3-a 18,923                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 20.51 (시작 +0.00) | v3-b → v3-a       | v3-a 17,069, v3-b 2         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.48 (시작 +34.63) | v3-a → v3-a       | v3-a 17,195                 |

### KILL r3

- 이벤트: 기동 36.9s 뒤, n_live 52836, 이벤트 시각까지 processed_at 행 53,865. event_signal KILL pid=53591; event_b_exited +0.13s
- app-a: +13.61 assigned telemetry-4; +13.81 assigned telemetry-0; +14.05 assigned telemetry-3; +74.55 revoke telemetry-4, telemetry-5; +74.55 revoke telemetry-0, telemetry-1; +74.55 revoke telemetry-2, telemetry-3; +74.55 [rebalance] revoked [telemetry-0, telemetry-1]; +74.55 [rebalance] revoked [telemetry-2, telemetry-3]; +74.55 [rebalance] revoked [telemetry-4, telemetry-5]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 20.15 (시작 +0.00) | v3-b → v3-a       | v3-a 18,799, v3-b 1         |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.81 (시작 +37.06) | v3-a → v3-a       | v3-a 17,722                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.85 (시작 +36.80) | v3-a → v3-a       | v3-a 18,426                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 19.94 (시작 +0.00) | v3-b → v3-a       | v3-a 18,890, v3-b 2         |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.13 (시작 +0.00) | v3-b → v3-a       | v3-a 17,023, v3-b 2         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.76 (시작 +33.53) | v3-a → v3-a       | v3-a 17,164                 |

## 실행별: 전체 처리 멈춤·10초 구간 처리량·끝까지 걸린 시간

| 시나리오 | 회차 | 전체 처리 멈춤 최장 s (이벤트 기준 시작) | 기동 → 첫 처리 s | 기동 → 마지막 처리 s | S0 중앙값 대비 s | 10초 구간 처리 묶음 (기동 기준, 굵게 = 이벤트가 든 구간)                                                                             |
| -------- | ---- | ---------------------------------------- | ---------------- | -------------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| S0       | r1   | 0.04 (시작 +34.33)                       | 7.01             | 81.0                 | -5.3             | 0s 2,899, 10s 15,782, 20s 22,234, **30s 21,843**, 40s 23,058, 50s 25,354, 60s 24,248, 70s 24,624, 80s 1,852                          |
| S0       | r2   | 0.02 (시작 +15.89)                       | 6.61             | 90.4                 | +4.1             | 0s 2,116, 10s 13,727, 20s 20,131, **30s 23,128**, 40s 18,815, 50s 18,180, 60s 21,942, 70s 22,296, 80s 20,897, 90s 662                |
| S0       | r3   | 0.02 (시작 -6.73)                        | 7.02             | 86.3                 | +0.0             | 0s 1,694, 10s 13,952, 20s 21,950, **30s 23,575**, 40s 23,411, 50s 19,879, 60s 22,666, 70s 22,347, 80s 12,420                         |
| OUT      | r1   | 3.98 (시작 -7.51)                        | 5.91             | 93.9                 | +7.6             | 0s 3,547, 10s 15,855, 20s 20,750, 30s 12,381, **40s 10,853**, 50s 16,494, 60s 23,595, 70s 25,131, 80s 24,981, 90s 8,307              |
| OUT      | r2   | 1.09 (시작 +8.88)                        | 5.83             | 99.1                 | +12.8            | 0s 3,269, 10s 12,785, 20s 18,079, **30s 19,068**, 40s 11,246, 50s 14,720, 60s 20,492, 70s 22,437, 80s 22,409, 90s 17,389             |
| OUT      | r3   | 2.15 (시작 +10.52)                       | 5.91             | 101.8                | +15.5            | 0s 3,030, 10s 12,554, 20s 18,052, 30s 18,725, **40s 12,912**, 50s 8,435, 60s 19,597, 70s 22,179, 80s 22,520, 90s 21,533, 100s 2,357  |
| TERM     | r1   | 0.62 (시작 +2.38)                        | 6.67             | 97.1                 | +10.9            | 0s 2,711, 10s 14,793, 20s 22,788, **30s 19,647**, 40s 14,946, 50s 18,847, 60s 18,635, 70s 19,221, 80s 18,609, 90s 11,697             |
| TERM     | r2   | 0.52 (시작 +5.64)                        | 6.46             | 99.4                 | +13.1            | 0s 2,350, 10s 13,703, 20s 23,004, **30s 21,289**, 40s 13,189, 50s 18,031, 60s 17,447, 70s 18,310, 80s 18,392, 90s 16,179             |
| TERM     | r3   | 0.52 (시작 +5.05)                        | 7.63             | 105.6                | +19.3            | 0s 1,133, 10s 12,513, 20s 20,597, **30s 20,945**, 40s 11,315, 50s 17,153, 60s 16,943, 70s 17,463, 80s 17,982, 90s 18,043, 100s 7,807 |
| KILL     | r1   | 0.61 (시작 +11.77)                       | 7.01             | 97.3                 | +11.0            | 0s 2,234, 10s 14,360, 20s 23,896, **30s 21,251**, 40s 15,895, 50s 16,248, 60s 18,564, 70s 17,740, 80s 19,015, 90s 12,691             |
| KILL     | r2   | 0.28 (시작 +13.68)                       | 7.08             | 100.7                | +14.4            | 0s 2,149, 10s 14,088, 20s 22,476, **30s 21,178**, 40s 16,835, 50s 12,727, 60s 18,372, 70s 17,510, 80s 18,388, 90s 17,374, 100s 797   |
| KILL     | r3   | 0.02 (시작 +6.80)                        | 6.81             | 102.0                | +15.7            | 0s 2,576, 10s 13,309, 20s 21,877, **30s 21,115**, 40s 16,216, 50s 13,489, 60s 18,137, 70s 17,466, 80s 17,594, 90s 17,494, 100s 2,621 |

## 실행별: 재정렬 버퍼·기타 로그

| 시나리오 | 회차 | drop queues 줄 | drop queues 시각·내용                                                                                                             | stall 줄  | stall 시각                                                                                                                                                                                                 | gap 포기 줄 (이벤트 뒤 30s 안) | [rebalance] revoked 줄 | [rebalance] lost 줄 | [commit] rejected 줄 |
| -------- | ---- | -------------- | --------------------------------------------------------------------------------------------------------------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------ | ---------------------- | ------------------- | -------------------- |
| S0       | r1   | a 0 / b 0      | –                                                                                                                                 | a 0 / b 0 | –                                                                                                                                                                                                          | a 64 / b 53                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| S0       | r2   | a 0 / b 0      | –                                                                                                                                 | a 0 / b 0 | –                                                                                                                                                                                                          | a 57 / b 49                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| S0       | r3   | a 0 / b 0      | –                                                                                                                                 | a 0 / b 0 | –                                                                                                                                                                                                          | a 55 / b 56                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r1   | a 3 / b 0      | a +7.30 drop queues partition=4 chunks=77; a +7.38 drop queues partition=5 chunks=69; a +7.41 drop queues partition=3 chunks=69   | a 6 / b 0 | a -3.54 stall partition=3 3979ms; a -3.54 stall partition=4 3980ms; a -3.53 stall partition=5 3980ms; a -3.48 stall partition=0 4601ms; a -3.41 stall partition=2 4631ms; a -3.21 stall partition=1 4732ms | a 50 / b 52                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r2   | a 3 / b 0      | a +7.49 drop queues partition=4 chunks=74; a +7.59 drop queues partition=5 chunks=86; a +7.88 drop queues partition=3 chunks=63   | a 3 / b 0 | a -28.42 stall partition=5 2510ms; a -28.39 stall partition=4 2535ms; a -28.35 stall partition=3 2522ms                                                                                                    | a 51 / b 48                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r3   | a 3 / b 0      | a +9.96 drop queues partition=3 chunks=69; a +10.29 drop queues partition=5 chunks=65; a +10.50 drop queues partition=4 chunks=63 | a 3 / b 0 | a -28.97 stall partition=5 2560ms; a -28.92 stall partition=3 2562ms; a -28.91 stall partition=4 2611ms                                                                                                    | a 51 / b 48                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r1   | a 0 / b 3      | b +0.08 drop queues partition=3 chunks=82; b +0.18 drop queues partition=5 chunks=56; b +0.28 drop queues partition=0 chunks=81   | a 0 / b 0 | –                                                                                                                                                                                                          | a 101 / b 0                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r2   | a 0 / b 3      | b +0.71 drop queues partition=3 chunks=76; b +0.92 drop queues partition=1 chunks=73; b +0.94 drop queues partition=5 chunks=50   | a 0 / b 0 | –                                                                                                                                                                                                          | a 100 / b 0                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r3   | a 0 / b 3      | b +0.40 drop queues partition=3 chunks=76; b +0.53 drop queues partition=0 chunks=86; b +0.60 drop queues partition=4 chunks=77   | a 0 / b 0 | –                                                                                                                                                                                                          | a 100 / b 0                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r1   | a 0 / b 0      | –                                                                                                                                 | a 0 / b 0 | –                                                                                                                                                                                                          | a 84 / b 0                     | a 3 / b 0              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r2   | a 0 / b 0      | –                                                                                                                                 | a 0 / b 0 | –                                                                                                                                                                                                          | a 73 / b 0                     | a 3 / b 0              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r3   | a 0 / b 0      | –                                                                                                                                 | a 0 / b 0 | –                                                                                                                                                                                                          | a 68 / b 0                     | a 3 / b 0              | a 0 / b 0           | a 0 / b 0            |

## 실행별: [reorder] rebalance 줄 (계속 맡는 파티션의 gap 대기 보정)

| 시나리오 | 회차 | 인스턴스 | 줄  | 이벤트 기준 시각 · 파티션 · 보정 ms · 밀린 차량 수                                                                                                              |
| -------- | ---- | -------- | --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | a        | 0   | –                                                                                                                                                               |
| S0       | r1   | b        | 0   | –                                                                                                                                                               |
| S0       | r2   | a        | 0   | –                                                                                                                                                               |
| S0       | r2   | b        | 0   | –                                                                                                                                                               |
| S0       | r3   | a        | 0   | –                                                                                                                                                               |
| S0       | r3   | b        | 0   | –                                                                                                                                                               |
| OUT      | r1   | a        | 6   | +7.30 p1 1,865ms 차량 44; +7.39 p2 1,068ms 차량 48; +7.41 p0 1,052ms 차량 57; +9.43 p1 1,062ms 차량 45; +9.53 p2 1,051ms 차량 48; +9.54 p0 1,048ms 차량 57      |
| OUT      | r1   | b        | 0   | –                                                                                                                                                               |
| OUT      | r2   | a        | 6   | +7.49 p1 2ms 차량 34; +7.59 p2 1ms 차량 45; +7.88 p0 2ms 차량 62; +9.94 p0 1,068ms 차량 60; +10.25 p1 1,048ms 차량 51; +10.68 p2 1,031ms 차량 54                |
| OUT      | r2   | b        | 0   | –                                                                                                                                                               |
| OUT      | r3   | a        | 6   | +9.96 p0 1,245ms 차량 54; +10.29 p2 1,067ms 차량 48; +10.50 p1 1,127ms 차량 50; +12.65 p1 1,059ms 차량 50; +13.19 p0 1,028ms 차량 53; +13.49 p2 1,027ms 차량 48 |
| OUT      | r3   | b        | 0   | –                                                                                                                                                               |
| TERM     | r1   | a        | 3   | +3.00 p2 1,068ms 차량 42; +3.22 p1 1,046ms 차량 31; +3.42 p4 1,036ms 차량 55                                                                                    |
| TERM     | r1   | b        | 0   | –                                                                                                                                                               |
| TERM     | r2   | a        | 3   | +3.22 p2 2ms 차량 44; +3.46 p4 1,033ms 차량 53; +3.80 p0 1,029ms 차량 49                                                                                        |
| TERM     | r2   | b        | 0   | –                                                                                                                                                               |
| TERM     | r3   | a        | 3   | +2.30 p1 2ms 차량 40; +2.50 p2 1,012ms 차량 45; +2.63 p5 1,015ms 차량 53                                                                                        |
| TERM     | r3   | b        | 0   | –                                                                                                                                                               |
| KILL     | r1   | a        | 3   | +12.35 p3 1,040ms 차량 16; +12.61 p5 1,033ms 차량 43; +12.80 p1 1,036ms 차량 26                                                                                 |
| KILL     | r1   | b        | 0   | –                                                                                                                                                               |
| KILL     | r2   | a        | 3   | +13.95 p1 1,057ms 차량 27; +14.46 p3 1,041ms 차량 26; +14.72 p5 1,034ms 차량 34                                                                                 |
| KILL     | r2   | b        | 0   | –                                                                                                                                                               |
| KILL     | r3   | a        | 3   | +13.61 p5 1,033ms 차량 27; +13.81 p1 2ms 차량 30; +14.05 p2 1,025ms 차량 21                                                                                     |
| KILL     | r3   | b        | 0   | –                                                                                                                                                               |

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
| S0       | r1   | -1 / -1 / -1 / -1                                                           | -19.0s / 12024                                | 90 / 159,533                        | 6                   |
| S0       | r2   | -1 / -1 / -1 / -1                                                           | -21.0s / 10154                                | 90 / 160,511                        | 6                   |
| S0       | r3   | -1 / -1 / -1 / -1                                                           | -19.6s / 10097                                | 90 / 160,681                        | 6                   |
| OUT      | r1   | -1 / -1 / -1 / -1                                                           | -24.5s / 11626                                | 102 / 164,396                       | 6                   |
| OUT      | r2   | -1 / -1 / -1 / -1                                                           | -21.8s / 11111                                | 114 / 164,406                       | 6                   |
| OUT      | r3   | -1 / -1 / -1 / -1                                                           | -22.6s / 12171                                | 114 / 164,007                       | 6                   |
| TERM     | r1   | -1 / -1 / -1 / -1                                                           | -18.4s / 11168                                | 108 / 164,168                       | 6                   |
| TERM     | r2   | -1 / -1 / -1 / -1                                                           | -20.3s / 11887                                | 102 / 165,025                       | 6                   |
| TERM     | r3   | -1 / -1 / -1 / -1                                                           | -20.2s / 11176                                | 114 / 164,310                       | 12                  |
| KILL     | r1   | -1 / -1 / -1 / -1                                                           | -18.5s / 12271                                | 108 / 166,525                       | 6                   |
| KILL     | r2   | -1 / -1 / -1 / -1                                                           | -19.5s / 11958                                | 108 / 166,713                       | 6                   |
| KILL     | r3   | -1 / -1 / -1 / -1                                                           | -19.5s / 10609                                | 108 / 165,831                       | 6                   |

## 관찰

1. **정확도**: 12실행 모두 chunk_log 161,894행, 누락·중복·순서 오류 0.0%, 오탐 7(OUT r1만 8), 트립 99.9%, LATE 200~202, gap timeout 포기 0. eager 12실행은 오탐 7(TERM r1만 8), LATE 200~202, gap timeout 0.
2. **중복 (`[dedup]` 줄 합)**: OUT 3,545 / 3,637 / 3,641 (eager 7,890 / 8,026 / 7,960), TERM 4,157 / 3,769 / 3,850 (eager 8,030 / 8,026 / 7,914), KILL 5,181 / 4,986 / 5,114 (eager 4,503 / 4,966 / 4,641). S0 0.
   - 옮겨진 파티션 3개: 파티션마다 1,037~1,873개, 오프셋 한 구간(범위 1,110~1,936). OUT은 v3-b의 p3·p4·p5, TERM·KILL은 v3-a가 받은 v3-b의 3개.
   - 계속 맡은 파티션: v3-a에서 실행마다 2~3개 파티션에 1~4줄, 줄마다 한 오프셋(같은 오프셋이 반복). 그래서 재전달 파티션 수가 OUT 5·6·6, TERM 6·5·5, KILL 6·6·5다(eager OUT·TERM 6, KILL 3).
3. **계속 맡은 파티션의 재시도 (coop에서만)**: v3-a 앱 로그에 `Failing OffsetCommit request since the consumer is not part of an active group` → `Seeking to offset {o} for partition telemetry-{p}` → `Record in retry and not yet recovered`(spring-kafka, INFO)가 찍혔다. `Record in retry` 줄 수: OUT 9 / 7 / 11 (이벤트 뒤 +7.29~+13.49s), TERM 3 / 2 / 2 (+2.49~+3.80s), KILL 3 / 3 / 2 (+12.34~+14.71s). S0 0, v3-b 0, eager 12실행 모두 0.
   - 시각은 반납(revoke)과 마지막 할당 사이, 또는 TERM·KILL에서 v3-a가 파티션을 받은 시각과 같다(±0.01s). seek 다음 레코드가 `[dedup]`으로 다시 처리되고, 약 1초 간격으로 반복됐다(OUT r1 p0 offset 2540210: 00:31:32.187·33.261·34.316 seek → 각각 `[dedup]`).
   - `[commit] rejected`(CommitFailedException을 잡을 때 찍는 WARN)·WARN/ERROR·`[retry]`·`[infra]`·DLQ·vehicle_hold는 0이다.
   - 코드(읽기만): `TelemetryConsumer.onMessage`는 `onChunk` 뒤 `offsetCommitter.maybeCommit(consumer)`(commitSync)를 부른다. `OffsetCommitter.commit`은 `CommitFailedException`만 잡는다. 에러 핸들러는 `DefaultErrorHandler(FixedBackOff(1s, 무제한))`. kafka-clients 3.9.1 `ConsumerCoordinator` 바이트코드에서 이 로그 문자열 다음은 `rebalanceInProgress()`가 참이면 `RebalanceInProgressException`, 아니면 `CommitFailedException`을 만든다.
4. **drop queues**: OUT 3줄(v3-a가 반납한 p3·p4·p5, 63~86묶음), TERM 3줄(v3-b가 반납한 3개, 50~86묶음), KILL 0. eager는 OUT·TERM 6줄(모든 파티션), KILL 0.
5. **`[reorder] rebalance` 줄**: OUT 실행마다 6줄(v3-a p0·p1·p2 각 2번: 반납 직후 1라운드, 마지막 할당 때 2라운드), TERM·KILL 3줄(v3-a 스레드마다 파티션을 받을 때 1번, 그 스레드가 계속 맡은 파티션). 보정 ms는 1,012~1,865 또는 1~2, 밀린 차량 16~62.
6. **재배정 시각 (이벤트 기준)**: OUT v3-b가 p3·p4·p5를 받은 시각 +9.4 / +9.9 / +12.7s (v3-b UP +3.99 / +4.70 / +5.23s, v3-a 반납 +7.29~+10.50s). eager OUT +5.4 / +6.7 / +6.8s (v3-b UP +3.81 / +4.50 / +4.04s). TERM +2.3~+3.8s (eager +1.7~+3.5s). KILL +12.3~+14.7s (eager +44.7~+46.2s).
7. **파티션 최장 멈춤 (b)**: OUT 6.66 / 6.60 / 6.78s (eager 4.08 / 5.63 / 5.78s), 옮겨진 p3·p4·p5에서. 계속 맡은 p0·p1·p2는 1.39~4.28s. TERM 9.42 / 8.43 / 8.45s (eager 5.43 / 6.41 / 7.28s), 옮겨진 3개에서. KILL 18.88 / 20.51 / 20.15s (eager 46.09 / 47.56 / 48.05s).
8. **전체 처리 최장 멈춤 (이벤트 −10~+120s)**: OUT 3.98(시작 −7.51s) / 1.09 / 2.15s (eager 2.39 / 2.15 / 2.61s), TERM 0.62 / 0.52 / 0.52s (eager 2.34 / 2.15 / 2.12s), KILL 0.61 / 0.28 / 0.02s (eager 16.66 / 16.85 / 18.17s). S0 0.02~0.04s.
9. **끝나는 시간**: S0 기동 → 마지막 처리 81.0 / 90.4 / 86.3s, 중앙값 86.3s (eager 77.7 / 84.9 / 81.3s, 81.3s). 각자 S0 중앙값 대비 OUT +7.6 / +12.8 / +15.5s (eager +6.9 / +16.8 / +15.4s), TERM +10.9 / +13.1 / +19.3s (eager +11.3 / +17.2 / +17.9s), KILL +11.0 / +14.4 / +15.7s (eager +25.7 / +30.6 / +30.0s).
10. **stall 줄**: OUT에서만, 모두 이벤트 전 v3-a 혼자일 때. r1 6줄(−3.54~−3.21s, p0~p5, 3,979~4,732ms), r2·r3 3줄씩(−28.4·−29.0s, p3·p4·p5, 2,510~2,611ms). check2 OUT도 3줄(p3·p4·p5, 2,675~2,755ms, 이벤트 약 24s 전). S0·TERM·KILL 0. eager 12실행은 KILL r2 1줄.
11. **그 밖**: DLQ·vehicle_hold·`[infra]`·`[retry]`·`[conflict]`·`[commit] rejected`·`[rebalance] lost` 모두 0, WARN/ERROR 없음, 끝 LAG 0.
12. **통계 고정**: 12실행 모두 기동 직전 4개 테이블 reltuples −1, autovacuum 되돌림은 이벤트 −24.5~−18.4s(n_live 10,097~12,271), chunk_log seq_scan 5초 표본당 최대 6(TERM r3만 12).
13. **회귀**: reg-hyb r1은 hybrid.md r1과 포기·LATE 번호가 같다. B2-hyb r1은 stall.md r1과 포기·LATE 번호가 같고, stall 줄 6(shifted 합 7) 뒤 timeout 포기 0으로 stall.md 3실행·hybrid-backlog.md r1과 같다. DB 정지 동안 그룹에서 빠지거나(lost) 반납한 줄은 없다.

## 커밋 거절 처리 뒤 다시 측정

위 측정(이하 coop)에서 본 관찰 3(리밸런스 중 `commitSync`가 `RebalanceInProgressException`으로 거절되어 에러 핸들러가 seek·재시도)을 고친 코드로 4c 12실행을 다시 쟀다(이하 coop2). 관찰만 적는다.

### 조건

- 코드: HEAD `a363539` (`9ae31b5` 위 두 커밋, 모두 `OffsetCommitter`).
  - `fed05bf`: `OffsetCommitter.commit`이 `RebalanceInProgressException`을 잡아 INFO `[commit] deferred, rebalance in progress: {파티션}`만 찍고 넘어간다. `tracker.markCommitted`는 하지 않는다.
  - `a363539`: 컨슈머별 `retryAfterMs`. 거절되면 now + commit-interval(1s)까지 주기 커밋(`maybeCommit`)을 건너뛴다. `commitNow`(반납·유휴)는 미루지 않는다. 커밋이 성공하면 그 컨슈머의 `retryAfterMs`를 지운다.
- v3-event bootJar: 12-11 08:48 빌드(`a363539`). jar 안 `OffsetCommitter.class`에 `retryAfterMs`가 있다. 설정(cooperative-sticky, session 10s, heartbeat 3s, listener 블록)은 위와 같다.
- 실행 시각: check3 08:12~08:14, check4 08:50~08:51, 회귀 08:52~08:53, 12실행 08:53~09:23, OUT r1 다시 13:08~13:10.
- 결과 위치: `bench/rebalance/raw-coop/check3`, `raw-coop/check4`, `bench/hybrid-backlog/raw-coop2/reg-hyb/r1`, `bench/rebalance/raw-coop2/{S0,OUT,TERM,KILL}/r1~r3`, 제외한 실행 `raw-coop2/excluded/OUT-r1`.

#### OUT r1 제외와 run.sh 변경

- 처음 돌린 coop2 OUT r1(08:56)은 기동 직전 reltuples가 chunk_log·trip_event·vehicle_state 0, vehicle_hold −1이었다(다른 11실행과 위 coop·eager 24실행은 4개 모두 −1). `last_autovacuum`·`last_autoanalyze`가 08:56:05.27로, reset 끝(`reset_done` 08:56:05.160)과 autovacuum 끄기(`stats_set` 08:56:05.968) 사이다. 처리 구간 chunk_log seq_scan +7,042, 5초 표본당 최대 3,108(다른 실행 84~120, 6~12). 결과 행은 161,894, 누락 0.0%, 오탐 8. `raw-coop2/excluded/OUT-r1`로 옮겨 두고 표에서 뺐다. 같은 조건으로 OUT r1만 다시 1회 돌렸다(13:08, 기동 직전 reltuples 4개 −1, reloptions `autovacuum_enabled=false`, seq_scan +96, 표본당 최대 6).
- `bench/rebalance/run.sh`: 4개 테이블 `autovacuum_enabled=false`를 `/admin/reset` 호출 전으로 옮겼다(meta.txt에 `stats_set`이 `reset_done`보다 먼저 찍힌다). 기동 직전 4개 테이블 reltuples가 모두 −1이 아니면 `STOP … pre-start reltuples not all -1`로 멈춘다. 다시 돌린 OUT r1부터 이 순서다(나머지 11실행은 reset 뒤에 껐다).
- `bench/saturation/drain.sh`(STATS=Y): 같은 순서·같은 검사로 고쳤다. STATS=X(reset 뒤 ANALYZE)는 그대로. 이 스크립트로 다시 잰 것은 없다.
- `run.sh`는 tags.txt에 `[commit] deferred`를 세고, `*-rebalance.log`에 `[commit]` 줄을 넣는다.
- `analyze.py`·`compare.py`는 `{S0,OUT,TERM,KILL}/r*`만 읽어 `excluded/`는 읽지 않는다.

#### 단위 테스트

`./gradlew :v3-event:test` 전체 55개 통과, 3번 돌려 3번 모두 55개 (위 50개 + 새 [OffsetCommitterTest](../../v3-event/src/test/java/com/fms/v3/domain/detection/offset/OffsetCommitterTest.java) 5개). 가짜 컨슈머는 kafka-clients `MockConsumer`를 상속해 `commitSync(Map)` 호출을 기록하고 설정에 따라 `RebalanceInProgressException`을 던진다. OffsetTracker는 실제 객체, commit-interval 300ms.

| 테스트 | 확인 내용                                                                                                                                |
| ------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| a      | 거절 뒤 같은 컨슈머의 `maybeCommit` 10번(간격 안, 레코드 처리 사이)에 `commitSync`는 처음 1번뿐                                          |
| b      | 간격(350ms) 뒤 다시 부르고 거절된 위치(11)를 커밋, 성공 뒤 `committable`이 비어 있음(markCommitted). 그다음 진전(12)은 간격 뒤 바로 커밋 |
| c      | 미루는 중에도 `commitNow(p1)`는 `commitSync`를 부르고 성공(p1 markCommitted). 그 뒤 `maybeCommit`은 간격을 기다리지 않고 p0를 커밋       |
| c2     | 미루는 중 `commitNow`도 거절되면: `commitNow`는 매번 부른다(2번), 뒤 `maybeCommit`은 부르지 않는다                                       |
| d      | 컨슈머 A가 거절돼 미루는 동안 컨슈머 B의 `maybeCommit`은 바로 커밋                                                                       |

- c는 처음에 "commitNow가 성공한 뒤에도 주기 커밋은 간격까지 미룬다"는 단언을 넣었다가 실패했다(`commitSync` 3번). 코드는 커밋이 성공하면 `retryAfterMs.remove(consumer)`로 미룸을 지운다. 요청한 (c)(미루는 중에도 commitNow는 부른다)와 별개로 내가 덧붙인 단언이라, 코드 동작에 맞춰 "성공 뒤 다음 maybeCommit은 바로 커밋"으로 바꿨다. c2는 그때 더한 것이다.

#### 확인 실행 (OUT 1회씩)

|                                         | check3 (`fed05bf`)                                                                       | check4 (`a363539`)                      |
| --------------------------------------- | ---------------------------------------------------------------------------------------- | --------------------------------------- |
| 결과                                    | 누락 0.0%, 오탐 7, 트립 99.9%                                                            | 누락 0.0%, 오탐 7, 트립 99.9%           |
| `Failing OffsetCommit` (kafka-clients)  | v3-a 3,058                                                                               | v3-a 11                                 |
| `[commit] deferred`                     | v3-a 3,058 (0-0 1,084, 0-1 859, 0-2 1,115)                                               | v3-a 11 (0-0 4, 0-1 4, 0-2 3)           |
| deferred 시각                           | 스레드마다 1라운드 join(08:12:58.4~58.9) ~ 2라운드 sync(08:13:01.417~01.420), 레코드마다 | 08:50:33.6~37.7, 스레드마다 약 1초 간격 |
| `Seeking to offset` / `Record in retry` | 0 / 0                                                                                    | 0 / 0                                   |
| 계속 맡은 파티션 단발 `[dedup]`         | v3-a 0 (coop OUT r1 6)                                                                   | v3-a 0                                  |
| 옮겨진 파티션 `[dedup]`                 | v3-b 3,693 (p3·p4·p5)                                                                    | v3-b 3,652 (p3·p4·p5)                   |
| LAG 0 (5초 표본)                        | 이벤트 +56.6s, v3-a 종료 반납 +62.8s 전                                                  | 이벤트 +55.0s, v3-a 종료 반납 +62.7s 전 |
| 끝 LAG / gap timeout / WARN             | 0 / 0 / 0                                                                                | 0 / 0 / 0                               |

- check3에서 deferred가 레코드마다 찍혀 12실행 전에 멈췄다. check4 뒤 12실행을 돌렸다.
- 성공한 커밋은 debug 로그라 보이지 않는다. 리밸런스 뒤 첫 정상 커밋 시각 대신, LAG 합 5초 표본이 마지막 deferred 뒤에도 계속 줄고 v3-a 종료 반납 전에 0이 된 것을 적는다(lag.csv는 합만 있어 파티션별로는 볼 수 없다).

| 실행                        | 마지막 deferred (이벤트 기준 s) | LAG 0 첫 표본         | v3-a 종료 반납        |
| --------------------------- | ------------------------------- | --------------------- | --------------------- |
| check4 OUT                  | +8.71                           | +55.0                 | +62.7                 |
| coop2 OUT r1 (다시 돌린 것) | +8.66                           | +56.1                 | +68.0                 |
| coop2 OUT r2 / r3           | +8.72 / +11.18                  | +67.5 / +69.1         | +76.8 / +73.2         |
| coop2 TERM r1 / r2 / r3     | +3.95 / +3.63 / +2.62           | +58.9 / +65.5 / +69.0 | +66.6 / +74.6 / +77.6 |
| coop2 KILL r1 / r2 / r3     | +11.57 / +12.66 / +11.82        | +66.9 / +70.2 / +70.2 | +74.4 / +81.5 / +81.5 |

#### 회귀 (`OUT_DIR=bench/hybrid-backlog/raw-coop2 REG_RUNS=1 B2_RUNS= bench/hybrid-backlog/run.sh`)

| 실행               | 누락률 / 오탐 / 트립 | LATE | 포기 timeout / watermark | 최대 지연 ms (묶음) | p99 ms (chunk_log) | stall 줄 | [infra] | [dedup] |
| ------------------ | -------------------- | ---- | ------------------------ | ------------------- | ------------------ | -------- | ------- | ------- |
| reg-hyb r1 (coop2) | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,018 (car-007#37)  | 2,010              | 0        | 0       | 0       |
| hybrid.md r1       | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,225 (car-007#37)  | 2,009              | 0        | 0       | 0       |

timeout 포기 번호·watermark 포기 번호·LATE 번호 모두 hybrid.md r1과 같다.

### eager / coop / coop2 비교 (`python3 bench/rebalance/compare.py eager=bench/rebalance/raw coop=bench/rebalance/raw-coop coop2=bench/rebalance/raw-coop2`)

정의는 위 "정의"·compare.py 머리말과 같다. 각 칸 r1 · r2 · r3.

S0 중앙값: eager 81.3s, coop 86.3s, coop2 87.1s

#### [dedup] 줄 합 / 재전달 파티션 수

| 시나리오 | eager r1 · r2 · r3                | coop r1 · r2 · r3                 | coop2 r1 · r2 · r3                |
| -------- | --------------------------------- | --------------------------------- | --------------------------------- |
| S0       | 0 / 0 · 0 / 0 · 0 / 0             | 0 / 0 · 0 / 0 · 0 / 0             | 0 / 0 · 0 / 0 · 0 / 0             |
| OUT      | 7,890 / 6 · 8,026 / 6 · 7,960 / 6 | 3,545 / 5 · 3,637 / 6 · 3,641 / 6 | 4,040 / 3 · 3,745 / 3 · 3,616 / 3 |
| TERM     | 8,030 / 6 · 8,026 / 6 · 7,914 / 6 | 4,157 / 6 · 3,769 / 5 · 3,850 / 5 | 4,275 / 3 · 4,274 / 3 · 4,175 / 3 |
| KILL     | 4,503 / 3 · 4,966 / 3 · 4,641 / 3 | 5,181 / 6 · 4,986 / 6 · 5,114 / 5 | 4,186 / 3 · 4,261 / 3 · 4,917 / 3 |

#### 파티션 최장 멈춤 s

| 시나리오 | eager r1 · r2 · r3    | coop r1 · r2 · r3     | coop2 r1 · r2 · r3    |
| -------- | --------------------- | --------------------- | --------------------- |
| S0       | 0.05 · 0.02 · 0.04    | 0.07 · 0.05 · 0.02    | 0.05 · 0.05 · 0.04    |
| OUT      | 4.08 · 5.63 · 5.78    | 6.66 · 6.60 · 6.78    | 6.37 · 8.04 · 7.10    |
| TERM     | 5.43 · 6.41 · 7.28    | 9.42 · 8.43 · 8.45    | 10.44 · 9.78 · 10.14  |
| KILL     | 46.09 · 47.56 · 48.05 | 18.88 · 20.51 · 20.15 | 17.82 · 19.62 · 19.72 |

#### 전체 처리 최장 멈춤 s

| 시나리오 | eager r1 · r2 · r3    | coop r1 · r2 · r3  | coop2 r1 · r2 · r3 |
| -------- | --------------------- | ------------------ | ------------------ |
| S0       | 0.03 · 0.02 · 0.03    | 0.04 · 0.02 · 0.02 | 0.03 · 0.02 · 0.03 |
| OUT      | 2.39 · 2.15 · 2.61    | 3.98 · 1.09 · 2.15 | 0.04 · 0.02 · 0.04 |
| TERM     | 2.34 · 2.15 · 2.12    | 0.62 · 0.52 · 0.52 | 0.48 · 0.59 · 0.61 |
| KILL     | 16.66 · 16.85 · 18.17 | 0.61 · 0.28 · 0.02 | 0.60 · 0.98 · 0.12 |

#### 재배정 시각 (이벤트 기준 s)

| 시나리오 | eager r1 · r2 · r3                      | coop r1 · r2 · r3                       | coop2 r1 · r2 · r3                      |
| -------- | --------------------------------------- | --------------------------------------- | --------------------------------------- |
| S0       | – · – · –                               | – · – · –                               | – · – · –                               |
| OUT      | +5.4~+5.4 · +6.7~+6.7 · +6.8~+6.8       | +9.4~+9.4 · +9.9~+9.9 · +12.7~+12.7     | +8.7~+8.7 · +9.4~+9.4 · +11.0~+11.0     |
| TERM     | +1.7~+1.7 · +3.5~+3.5 · +3.4~+3.4       | +3.0~+3.4 · +3.2~+3.8 · +2.3~+2.6       | +4.0~+4.1 · +3.7~+3.8 · +2.8~+2.8       |
| KILL     | +44.7~+44.7 · +45.9~+45.9 · +46.2~+46.2 | +12.3~+12.8 · +13.9~+14.7 · +13.6~+14.1 | +11.4~+12.2 · +12.9~+13.1 · +11.8~+12.2 |

#### 기동 → 마지막 처리 s

| 시나리오 | eager r1 · r2 · r3    | coop r1 · r2 · r3    | coop2 r1 · r2 · r3   |
| -------- | --------------------- | -------------------- | -------------------- |
| S0       | 77.7 · 84.9 · 81.3    | 81.0 · 90.4 · 86.3   | 81.7 · 87.1 · 92.1   |
| OUT      | 88.1 · 98.0 · 96.6    | 93.9 · 99.1 · 101.8  | 91.6 · 104.2 · 107.8 |
| TERM     | 92.6 · 98.4 · 99.2    | 97.1 · 99.4 · 105.6  | 91.1 · 102.5 · 107.6 |
| KILL     | 107.0 · 111.9 · 111.2 | 97.3 · 100.7 · 102.0 | 97.7 · 106.8 · 112.4 |

#### S0 중앙값 대비 s

| 시나리오 | eager r1 · r2 · r3    | coop r1 · r2 · r3     | coop2 r1 · r2 · r3    |
| -------- | --------------------- | --------------------- | --------------------- |
| S0       | -3.5 · +3.6 · +0.0    | -5.3 · +4.1 · +0.0    | -5.5 · +0.0 · +5.0    |
| OUT      | +6.9 · +16.8 · +15.4  | +7.6 · +12.8 · +15.5  | +4.5 · +17.0 · +20.6  |
| TERM     | +11.3 · +17.2 · +17.9 | +10.9 · +13.1 · +19.3 | +4.0 · +15.3 · +20.5  |
| KILL     | +25.7 · +30.6 · +30.0 | +11.0 · +14.4 · +15.7 | +10.6 · +19.7 · +25.3 |

#### drop queues 줄 (파티션)

| 시나리오 | eager r1 · r2 · r3                                     | coop r1 · r2 · r3                    | coop2 r1 · r2 · r3                   |
| -------- | ------------------------------------------------------ | ------------------------------------ | ------------------------------------ |
| S0       | 0 · 0 · 0                                              | 0 · 0 · 0                            | 0 · 0 · 0                            |
| OUT      | 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) | 3 (p3,4,5) · 3 (p3,4,5) · 3 (p3,4,5) | 3 (p3,4,5) · 3 (p3,4,5) · 3 (p3,4,5) |
| TERM     | 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) · 6 (p0,1,2,3,4,5) | 3 (p0,3,5) · 3 (p1,3,5) · 3 (p0,3,4) | 3 (p1,3,4) · 3 (p1,3,4) · 3 (p0,3,5) |
| KILL     | 0 · 0 · 0                                              | 0 · 0 · 0                            | 0 · 0 · 0                            |

#### 누락/중복/순서 · 오탐 · 트립

| 시나리오 | eager r1 · r2 · r3                                                             | coop r1 · r2 · r3                                                              | coop2 r1 · r2 · r3                                                             |
| -------- | ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------ |
| S0       | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% |
| OUT      | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 8, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% |
| TERM     | 0.0%/0.0%/0.0%, 8, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% |
| KILL     | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% | 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% · 0.0%/0.0%/0.0%, 7, 99.9% |

#### LATE

| 시나리오 | eager r1 · r2 · r3 | coop r1 · r2 · r3 | coop2 r1 · r2 · r3 |
| -------- | ------------------ | ----------------- | ------------------ |
| S0       | 200 · 202 · 200    | 200 · 200 · 200   | 201 · 200 · 200    |
| OUT      | 201 · 200 · 200    | 202 · 200 · 201   | 200 · 200 · 200    |
| TERM     | 201 · 200 · 200    | 200 · 200 · 200   | 200 · 200 · 201    |
| KILL     | 200 · 200 · 200    | 200 · 200 · 200   | 200 · 200 · 200    |

#### gap timeout 줄

| 시나리오 | eager r1 · r2 · r3 | coop r1 · r2 · r3 | coop2 r1 · r2 · r3 |
| -------- | ------------------ | ----------------- | ------------------ |
| S0       | 0 · 0 · 0          | 0 · 0 · 0         | 0 · 0 · 0          |
| OUT      | 0 · 0 · 0          | 0 · 0 · 0         | 0 · 0 · 0          |
| TERM     | 0 · 0 · 0          | 0 · 0 · 0         | 0 · 0 · 0          |
| KILL     | 0 · 0 · 0          | 0 · 0 · 0         | 0 · 0 · 0          |

#### [reorder] rebalance 줄

| 시나리오 | eager r1 · r2 · r3 | coop r1 · r2 · r3 | coop2 r1 · r2 · r3 |
| -------- | ------------------ | ----------------- | ------------------ |
| S0       | 0 · 0 · 0          | 0 · 0 · 0         | 0 · 0 · 0          |
| OUT      | 0 · 0 · 0          | 6 · 6 · 6         | 6 · 6 · 6          |
| TERM     | 0 · 0 · 0          | 3 · 3 · 3         | 3 · 3 · 3          |
| KILL     | 0 · 0 · 0          | 3 · 3 · 3         | 3 · 3 · 3          |

#### 커밋 거절 줄: Failing OffsetCommit / Record in retry / [commit] deferred

| 시나리오 | eager r1 · r2 · r3    | coop r1 · r2 · r3       | coop2 r1 · r2 · r3        |
| -------- | --------------------- | ----------------------- | ------------------------- |
| S0       | 0/0/0 · 0/0/0 · 0/0/0 | 0/0/0 · 0/0/0 · 0/0/0   | 0/0/0 · 0/0/0 · 0/0/0     |
| OUT      | 0/0/0 · 0/0/0 · 0/0/0 | 9/9/0 · 7/7/0 · 11/11/0 | 11/0/11 · 12/0/12 · 8/0/8 |
| TERM     | 0/0/0 · 0/0/0 · 0/0/0 | 3/3/0 · 2/2/0 · 2/2/0   | 3/0/3 · 3/0/3 · 3/0/3     |
| KILL     | 0/0/0 · 0/0/0 · 0/0/0 | 3/3/0 · 3/3/0 · 2/2/0   | 3/0/3 · 4/0/4 · 3/0/3     |

### 옮겨진 파티션 멈춤 분해 (이벤트 기준 s)

- 옮겨진 파티션 = 멈춤 (b)의 앞 행·뒤 행 processed_by가 다른 파티션. 그 멈춤 [마지막 처리 x, 첫 처리 y]을 나눈다.
- 반납 = 그 파티션이 든 `Revoke/Lost previously assigned partitions`·`[rebalance] revoked/lost` 줄 중 가장 이른 것(x − 0.5s부터). 새 할당 = 그 파티션이 든 `Adding newly assigned partitions` 줄 중 y 앞 마지막. cooperative에서 반납은 1라운드, 새 할당은 2라운드 줄이다. eager는 한 라운드 안의 반납·할당이다.
- KILL은 죽은 v3-b의 반납 줄이 없어 "마지막 처리 → 새 할당"을 한 칸으로 적는다.
- "새 할당 → 첫 처리"의 첫 처리는 processed_at(재정렬 버퍼에서 내보내 DB에 쓴 시각)이다.

칸: 마지막 처리 → 반납 / 반납 → 새 할당 / 새 할당 → 첫 처리 (s)

| 시나리오 | 쪽    | 회차 | 옮겨진 파티션 (처리 인스턴스) | 최장 파티션 · 멈춤 s (x → y) | 최장 파티션 분해                         | 반납 시각 · 새 할당 시각 | 옮겨진 파티션 전부: 멈춤 s = 분해                                                                                                                             |
| -------- | ----- | ---- | ----------------------------- | ---------------------------- | ---------------------------------------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OUT      | eager | r1   | p0 (a→b), p2 (a→b), p5 (a→b)  | p0 · 4.08 (+5.11 → +9.20)    | 0.28 / 0.01 / 3.80                       | +5.39 · +5.40            | p0 4.08 = 0.28 / 0.01 / 3.80; p2 3.62 = 0.00 / 0.08 / 3.54; p5 3.26 = 0.00 / 0.15 / 3.11                                                                      |
| OUT      | eager | r2   | p0 (a→b), p3 (a→b), p5 (a→b)  | p3 · 5.63 (+5.22 → +10.85)   | 1.42 / 0.02 / 4.19                       | +6.64 · +6.66            | p0 5.55 = 1.37 / 0.06 / 4.12; p3 5.63 = 1.42 / 0.02 / 4.19; p5 3.74 = 0.00 / 0.11 / 3.63                                                                      |
| OUT      | eager | r3   | p0 (a→b), p3 (a→b), p5 (a→b)  | p3 · 5.78 (+5.44 → +11.23)   | 0.99 / 0.39 / 4.40                       | +6.44 · +6.83            | p0 4.68 = 0.25 / 0.01 / 4.42; p3 5.78 = 0.99 / 0.39 / 4.40; p5 3.82 = 0.00 / 0.05 / 3.77                                                                      |
| OUT      | coop  | r1   | p3 (a→b), p4 (a→b), p5 (a→b)  | p3 · 6.66 (+5.85 → +12.51)   | 1.56 / 2.03 / 3.07                       | +7.40 · +9.44            | p3 6.66 = 1.56 / 2.03 / 3.07; p4 5.97 = 1.08 / 2.14 / 2.75; p5 6.12 = 1.26 / 2.06 / 2.80                                                                      |
| OUT      | coop  | r2   | p3 (a→b), p4 (a→b), p5 (a→b)  | p5 · 6.60 (+6.57 → +13.17)   | 1.02 / 2.36 / 3.22                       | +7.59 · +9.95            | p3 6.26 = 1.02 / 2.07 / 3.17; p4 5.44 = 0.33 / 2.46 / 2.64; p5 6.60 = 1.02 / 2.36 / 3.22                                                                      |
| OUT      | coop  | r3   | p3 (a→b), p4 (a→b), p5 (a→b)  | p3 · 6.78 (+8.91 → +15.70)   | 1.05 / 2.70 / 3.04                       | +9.96 · +12.66           | p3 6.78 = 1.05 / 2.70 / 3.04; p4 5.74 = 1.06 / 2.16 / 2.53; p5 6.71 = 1.62 / 2.36 / 2.73                                                                      |
| OUT      | coop2 | r1   | p3 (a→b), p4 (a→b), p5 (a→b)  | p4 · 6.37 (+5.83 → +12.19)   | 0.74 / 2.09 / 3.54                       | +6.57 · +8.66            | p3 6.27 = 0.52 / 1.99 / 3.76; p4 6.37 = 0.74 / 2.09 / 3.54; p5 6.21 = 0.62 / 2.10 / 3.49                                                                      |
| OUT      | coop2 | r2   | p3 (a→b), p4 (a→b), p5 (a→b)  | p3 · 8.04 (+6.33 → +14.37)   | 0.21 / 2.89 / 4.94                       | +6.54 · +9.44            | p3 8.04 = 0.21 / 2.89 / 4.94; p4 7.30 = 0.07 / 2.82 / 4.40; p5 7.00 = 0.16 / 2.72 / 4.11                                                                      |
| OUT      | coop2 | r3   | p3 (a→b), p4 (a→b), p5 (a→b)  | p3 · 7.10 (+8.65 → +15.75)   | 0.75 / 1.56 / 4.79                       | +9.40 · +10.96           | p3 7.10 = 0.75 / 1.56 / 4.79; p4 6.54 = 1.73 / 1.22 / 3.59; p5 6.49 = 0.89 / 1.58 / 4.02                                                                      |
| TERM     | eager | r1   | p1 (b→a), p2 (b→a), p4 (b→a)  | p2 · 5.43 (+0.51 → +5.94)    | 0.00 / 1.23 / 4.20                       | +0.51 · +1.74            | p1 4.60 = 0.00 / 1.23 / 3.37; p2 5.43 = 0.00 / 1.23 / 4.20; p4 4.55 = 0.00 / 1.19 / 3.36                                                                      |
| TERM     | eager | r2   | p1 (b→a), p2 (b→a), p4 (b→a)  | p1 · 6.41 (+0.72 → +7.13)    | 0.00 / 2.80 / 3.61                       | +0.72 · +3.52            | p1 6.41 = 0.00 / 2.80 / 3.61; p2 6.24 = 0.00 / 2.82 / 3.42; p4 6.31 = 0.00 / 3.05 / 3.26                                                                      |
| TERM     | eager | r3   | p0 (b→a), p2 (b→a), p4 (b→a)  | p2 · 7.28 (+0.12 → +7.40)    | 0.00 / 3.24 / 4.05                       | +0.12 · +3.36            | p0 6.88 = 0.00 / 3.30 / 3.58; p2 7.28 = 0.00 / 3.24 / 4.05; p4 6.83 = 0.00 / 3.10 / 3.74                                                                      |
| TERM     | coop  | r1   | p0 (b→a), p3 (b→a), p5 (b→a)  | p3 · 9.42 (+0.07 → +9.49)    | 0.00 / 2.92 / 6.49                       | +0.08 · +3.00            | p0 8.06 = 0.00 / 2.93 / 5.13; p3 9.42 = 0.00 / 2.92 / 6.49; p5 8.35 = 0.00 / 3.23 / 5.11                                                                      |
| TERM     | coop  | r2   | p1 (b→a), p3 (b→a), p5 (b→a)  | p3 · 8.43 (+0.71 → +9.14)    | 0.00 / 2.50 / 5.92                       | +0.71 · +3.22            | p1 8.30 = 0.00 / 2.88 / 5.42; p3 8.43 = 0.00 / 2.50 / 5.92; p5 7.65 = 0.00 / 2.52 / 5.13                                                                      |
| TERM     | coop  | r3   | p0 (b→a), p3 (b→a), p4 (b→a)  | p0 · 8.45 (+0.52 → +8.98)    | 0.00 / 1.77 / 6.68                       | +0.53 · +2.30            | p0 8.45 = 0.00 / 1.77 / 6.68; p3 7.73 = 0.00 / 2.09 / 5.63; p4 7.53 = 0.00 / 2.03 / 5.50                                                                      |
| TERM     | coop2 | r1   | p1 (b→a), p3 (b→a), p4 (b→a)  | p3 · 10.44 (+0.67 → +11.12)  | 0.00 / 3.44 / 7.00                       | +0.67 · +4.11            | p1 8.61 = 0.00 / 3.54 / 5.07; p3 10.44 = 0.00 / 3.44 / 7.00; p4 8.85 = 0.00 / 3.63 / 5.22                                                                     |
| TERM     | coop2 | r2   | p1 (b→a), p3 (b→a), p4 (b→a)  | p3 · 9.78 (+0.41 → +10.19)   | 0.00 / 3.40 / 6.38                       | +0.41 · +3.81            | p1 8.35 = 0.00 / 2.81 / 5.54; p3 9.78 = 0.00 / 3.40 / 6.38; p4 8.60 = 0.00 / 3.20 / 5.40                                                                      |
| TERM     | coop2 | r3   | p0 (b→a), p3 (b→a), p5 (b→a)  | p3 · 10.14 (+0.06 → +10.20)  | 0.00 / 2.75 / 7.39                       | +0.06 · +2.81            | p0 7.68 = 0.00 / 1.78 / 5.89; p3 10.14 = 0.00 / 2.75 / 7.39; p5 7.38 = 0.00 / 1.78 / 5.60                                                                     |
| KILL     | eager | r1   | p1 (b→a), p2 (b→a), p4 (b→a)  | p2 · 46.09 (+0.00 → +46.09)  | – / 44.67 (마지막 처리 → 새 할당) / 1.42 | – · +44.67               | p1 45.74 = – / 44.66 (마지막 처리 → 새 할당) / 1.08; p2 46.09 = – / 44.67 (마지막 처리 → 새 할당) / 1.42; p4 45.81 = – / 44.67 (마지막 처리 → 새 할당) / 1.14 |
| KILL     | eager | r2   | p1 (b→a), p3 (b→a), p4 (b→a)  | p4 · 47.56 (+0.00 → +47.57)  | – / 45.91 (마지막 처리 → 새 할당) / 1.66 | – · +45.91               | p1 47.30 = – / 45.91 (마지막 처리 → 새 할당) / 1.39; p3 47.56 = – / 45.91 (마지막 처리 → 새 할당) / 1.65; p4 47.56 = – / 45.91 (마지막 처리 → 새 할당) / 1.66 |
| KILL     | eager | r3   | p1 (b→a), p2 (b→a), p4 (b→a)  | p1 · 48.05 (+0.00 → +48.06)  | – / 46.20 (마지막 처리 → 새 할당) / 1.85 | – · +46.20               | p1 48.05 = – / 46.20 (마지막 처리 → 새 할당) / 1.85; p2 47.68 = – / 46.20 (마지막 처리 → 새 할당) / 1.48; p4 47.46 = – / 46.20 (마지막 처리 → 새 할당) / 1.26 |
| KILL     | coop  | r1   | p0 (b→a), p2 (b→a), p4 (b→a)  | p0 · 18.88 (+0.00 → +18.88)  | – / 12.80 (마지막 처리 → 새 할당) / 6.08 | – · +12.80               | p0 18.88 = – / 12.80 (마지막 처리 → 새 할당) / 6.08; p2 18.69 = – / 12.34 (마지막 처리 → 새 할당) / 6.35; p4 18.83 = – / 12.60 (마지막 처리 → 새 할당) / 6.23 |
| KILL     | coop  | r2   | p0 (b→a), p2 (b→a), p4 (b→a)  | p4 · 20.51 (+0.00 → +20.52)  | – / 14.71 (마지막 처리 → 새 할당) / 5.80 | – · +14.71               | p0 19.72 = – / 13.94 (마지막 처리 → 새 할당) / 5.78; p2 20.44 = – / 14.46 (마지막 처리 → 새 할당) / 5.98; p4 20.51 = – / 14.71 (마지막 처리 → 새 할당) / 5.80 |
| KILL     | coop  | r3   | p0 (b→a), p3 (b→a), p4 (b→a)  | p0 · 20.15 (+0.00 → +20.15)  | – / 13.81 (마지막 처리 → 새 할당) / 6.33 | – · +13.81               | p0 20.15 = – / 13.81 (마지막 처리 → 새 할당) / 6.33; p3 19.94 = – / 14.05 (마지막 처리 → 새 할당) / 5.89; p4 18.13 = – / 13.60 (마지막 처리 → 새 할당) / 4.53 |
| KILL     | coop2 | r1   | p1 (b→a), p2 (b→a), p4 (b→a)  | p2 · 17.82 (+0.00 → +17.82)  | – / 12.23 (마지막 처리 → 새 할당) / 5.59 | – · +12.23               | p1 17.65 = – / 11.37 (마지막 처리 → 새 할당) / 6.28; p2 17.82 = – / 12.23 (마지막 처리 → 새 할당) / 5.59; p4 17.11 = – / 11.57 (마지막 처리 → 새 할당) / 5.55 |
| KILL     | coop2 | r2   | p0 (b→a), p2 (b→a), p5 (b→a)  | p0 · 19.62 (+0.00 → +19.63)  | – / 12.88 (마지막 처리 → 새 할당) / 6.74 | – · +12.89               | p0 19.62 = – / 12.88 (마지막 처리 → 새 할당) / 6.74; p2 18.20 = – / 12.96 (마지막 처리 → 새 할당) / 5.24; p5 18.09 = – / 13.07 (마지막 처리 → 새 할당) / 5.02 |
| KILL     | coop2 | r3   | p0 (b→a), p2 (b→a), p5 (b→a)  | p2 · 19.72 (+0.00 → +19.72)  | – / 12.16 (마지막 처리 → 새 할당) / 7.56 | – · +12.16               | p0 18.76 = – / 11.79 (마지막 처리 → 새 할당) / 6.97; p2 19.72 = – / 12.16 (마지막 처리 → 새 할당) / 7.56; p5 17.64 = – / 11.96 (마지막 처리 → 새 할당) / 5.68 |

### 커밋 거절 줄 (coop2, `[commit] deferred` 스레드별)

| 시나리오 | 회차 | 인스턴스 | Failing OffsetCommit 줄 | [commit] deferred 줄 | 스레드별 줄 수 · 처음~끝 (이벤트 기준 s) · 파티션                                                                                           |
| -------- | ---- | -------- | ----------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| OUT      | r1   | a        | 11                      | 11                   | 0-0 3줄 +5.66~+8.66 ([telemetry-0]); 0-1 4줄 +5.76~+8.58 ([telemetry-1]); 0-2 4줄 +5.71~+8.58 ([telemetry-2])                               |
| OUT      | r2   | a        | 12                      | 12                   | 0-0 4줄 +6.38~+8.56 ([telemetry-0]); 0-1 4줄 +6.01~+8.62 ([telemetry-1], [telemetry-4]); 0-2 4줄 +6.17~+8.72 ([telemetry-2], [telemetry-5]) |
| OUT      | r3   | a        | 8                       | 8                    | 0-0 3줄 +7.94~+10.95 ([telemetry-0]); 0-1 2줄 +8.61~+10.61 ([telemetry-1]); 0-2 3줄 +8.18~+11.18 ([telemetry-2])                            |
| TERM     | r1   | a        | 3                       | 3                    | 0-0 1줄 +3.86~+3.86 ([telemetry-0]); 0-1 1줄 +3.56~+3.56 ([telemetry-2]); 0-2 1줄 +3.95~+3.95 ([telemetry-5])                               |
| TERM     | r2   | a        | 3                       | 3                    | 0-0 1줄 +3.53~+3.53 ([telemetry-0]); 0-1 1줄 +3.47~+3.47 ([telemetry-2]); 0-2 1줄 +3.63~+3.63 ([telemetry-5])                               |
| TERM     | r3   | a        | 3                       | 3                    | 0-0 1줄 +2.62~+2.62 ([telemetry-1]); 0-1 1줄 +2.41~+2.41 ([telemetry-2]); 0-2 1줄 +2.06~+2.06 ([telemetry-4])                               |
| KILL     | r1   | a        | 3                       | 3                    | 0-0 1줄 +11.36~+11.36 ([telemetry-0]); 0-1 1줄 +11.46~+11.46 ([telemetry-3]); 0-2 1줄 +11.57~+11.57 ([telemetry-5])                         |
| KILL     | r2   | a        | 4                       | 4                    | 0-0 1줄 +12.10~+12.10 ([telemetry-1]); 0-1 2줄 +11.64~+12.66 ([telemetry-3]); 0-2 1줄 +12.58~+12.58 ([telemetry-4])                         |
| KILL     | r3   | a        | 3                       | 3                    | 0-0 2줄 +10.73~+11.73 ([telemetry-1]); 0-2 1줄 +11.82~+11.82 ([telemetry-4])                                                                |

v3-b 줄은 모두 0이다. S0는 0.

### 원인 미상으로 남겼던 두 가지

#### stall 줄 (`python3 bench/rebalance/stalls.py …`)

stall 줄마다 그 시각 그 스레드가 맡은 파티션(앱 로그의 할당·반납 줄로 따라감)과 chunk_log processed_at 간격. processed_at은 재정렬 버퍼에서 내보낸 시각이라 poll 시각과 같지 않다. 4b x12(c3, eager range)는 [sustained.md](sustained.md) 관찰 10의 stall 줄이다.

| 실행                                      | 인스턴스 | stall 줄 시각 | 파티션 · ms | 스레드 · 맡은 파티션 | 멈춘 파티션 processed_at 간격 s (오프셋 차)      | 같은 스레드 다른 파티션 행 (간격 안) | 스레드 전체 최장 간격 s | 인스턴스 전체 최장 간격 s |
| ----------------------------------------- | -------- | ------------- | ----------- | -------------------- | ------------------------------------------------ | ------------------------------------ | ----------------------- | ------------------------- |
| bench/rebalance/raw-coop/OUT/r1           | v3-a     | 00:31:21.248  | p3 · 3,979  | 0-0 · p0,p3          | 3.98 (1)                                         | p0 0                                 | 3.98                    | 3.98                      |
| bench/rebalance/raw-coop/OUT/r1           | v3-a     | 00:31:21.248  | p4 · 3,980  | 0-1 · p1,p4          | 3.98 (2)                                         | p1 0                                 | 3.98                    | 3.98                      |
| bench/rebalance/raw-coop/OUT/r1           | v3-a     | 00:31:21.249  | p5 · 3,980  | 0-2 · p2,p5          | 3.98 (1)                                         | p2 0                                 | 3.98                    | 3.98                      |
| bench/rebalance/raw-coop/OUT/r1           | v3-a     | 00:31:21.306  | p0 · 4,601  | 0-0 · p0,p3          | 4.91 (1)                                         | p3 627                               | 3.98                    | 3.98                      |
| bench/rebalance/raw-coop/OUT/r1           | v3-a     | 00:31:21.369  | p2 · 4,631  | 0-2 · p2,p5          | 5.07 (1)                                         | p5 679                               | 3.98                    | 3.98                      |
| bench/rebalance/raw-coop/OUT/r1           | v3-a     | 00:31:21.577  | p1 · 4,732  | 0-1 · p1,p4          | 5.17 (485)                                       | p4 685                               | 3.98                    | 3.98                      |
| bench/rebalance/raw-coop/OUT/r2           | v3-a     | 00:40:14.360  | p5 · 2,510  | 0-2 · p2,p5          | 2.51 (2)                                         | p2 723                               | 0.03                    | 0.01                      |
| bench/rebalance/raw-coop/OUT/r2           | v3-a     | 00:40:14.391  | p4 · 2,535  | 0-1 · p1,p4          | 2.54 (1)                                         | p1 728                               | 0.01                    | 0.01                      |
| bench/rebalance/raw-coop/OUT/r2           | v3-a     | 00:40:14.426  | p3 · 2,522  | 0-0 · p0,p3          | 2.53 (1)                                         | p0 718                               | 0.03                    | 0.01                      |
| bench/rebalance/raw-coop/OUT/r3           | v3-a     | 00:49:45.285  | p5 · 2,560  | 0-2 · p2,p5          | 2.56 (2)                                         | p2 723                               | 0.02                    | 0.02                      |
| bench/rebalance/raw-coop/OUT/r3           | v3-a     | 00:49:45.337  | p3 · 2,562  | 0-0 · p0,p3          | 2.57 (1)                                         | p0 718                               | 0.02                    | 0.02                      |
| bench/rebalance/raw-coop/OUT/r3           | v3-a     | 00:49:45.343  | p4 · 2,611  | 0-1 · p1,p4          | 2.62 (1)                                         | p1 728                               | 0.02                    | 0.02                      |
| bench/rebalance/raw-coop/check2/OUT/r1    | v3-a     | 00:22:32.005  | p5 · 2,693  | 0-2 · p2,p5          | 2.69 (1)                                         | p2 724                               | 0.06                    | 0.04                      |
| bench/rebalance/raw-coop/check2/OUT/r1    | v3-a     | 00:22:32.027  | p3 · 2,675  | 0-0 · p0,p3          | 2.68 (1)                                         | p0 719                               | 0.04                    | 0.04                      |
| bench/rebalance/raw-coop/check2/OUT/r1    | v3-a     | 00:22:32.062  | p4 · 2,755  | 0-1 · p1,p4          | 2.76 (1)                                         | p1 729                               | 0.06                    | 0.04                      |
| bench/rebalance/raw-coop2/excluded/OUT-r1 | v3-a     | 08:56:41.984  | p3 · 2,739  | 0-0 · p0,p3          | 2.74 (1)                                         | p0 719                               | 0.03                    | 0.02                      |
| bench/rebalance/raw-coop2/excluded/OUT-r1 | v3-a     | 08:56:42.031  | p4 · 2,807  | 0-1 · p1,p4          | 2.81 (1)                                         | p1 728                               | 0.03                    | 0.02                      |
| bench/rebalance/raw-coop2/KILL/r1         | v3-a     | 09:02:33.595  | p5 · 2,530  | 0-2 · p4,p5          | 뒤 행 없음, 마지막 처리 09:02:24.931 (8.66s 전)  | p4 5,223                             | 0.02                    | 0.01                      |
| bench/rebalance/raw-coop2/KILL/r1         | v3-a     | 09:02:37.793  | p5 · 2,504  | 0-2 · p4,p5          | 뒤 행 없음, 마지막 처리 09:02:24.931 (12.86s 전) | p4 7,691                             | 0.02                    | 0.01                      |
| bench/rebalance/raw/KILL/r2               | v3-a     | 17:10:12.801  | p0 · 2,510  | 0-0 · p0,p1          | 뒤 행 없음, 마지막 처리 17:09:50.833 (21.97s 전) | p1 3,159                             | 16.85                   | 16.85                     |
| bench/sustained/raw/c3/x12/r1             | v3-a     | 16:10:22.121  | p5 · 2,524  | 0-2 · p4,p5          | 2.73 (1)                                         | p4 530                               | 0.03                    | 0.02                      |
| bench/sustained/raw/c3/x12/r1             | v3-a     | 16:10:22.269  | p2 · 2,584  | 0-1 · p2,p3          | 2.99 (1)                                         | p3 614                               | 0.02                    | 0.02                      |
| bench/sustained/raw/c3/x12/r2             | v3-a     | 16:19:38.164  | p5 · 3,107  | 0-2 · p4,p5          | 3.10 (1)                                         | p4 419                               | 0.05                    | 0.04                      |
| bench/sustained/raw/c3/x12/r2             | v3-a     | 16:19:38.519  | p1 · 3,075  | 0-0 · p0,p1          | 3.62 (1)                                         | p0 617                               | 0.07                    | 0.04                      |
| bench/sustained/raw/c3/x12/r2             | v3-a     | 16:19:38.645  | p2 · 3,420  | 0-1 · p2,p3          | 3.70 (1)                                         | p3 577                               | 0.06                    | 0.04                      |

- 시각은 그 실행의 이벤트 기준으로: coop OUT r1 −3.54~−3.21s, r2 −28.4s, r3 −29.0s, check2 약 −24s, 제외한 coop2 OUT-r1 −28.4s, coop2 KILL r1 +53.37·+57.57s, eager KILL r2 +52.4s.
- coop OUT r1 구간(00:31:17~00:31:21)의 샘플러 표본 간격: docker.csv(0.5초 간격) 00:31:17.258 → 00:31:21.733 4.48s, java.csv 최대 간격 4.98s(00:31:16.467부터). pg_activity·pg_tables·lag.csv(5초)는 5.00~5.09s.
- coop2 12실행(다시 돌린 OUT r1 포함)의 stall 줄은 KILL r1 2줄뿐이다.

#### S0 끝나는 시간

|                                                                           | r1 · r2 · r3 기동 → 마지막 처리 s | 중앙값 s | (최대 − 최소) / 중앙값 | 처리량 묶음/s (첫 → 마지막 처리) |
| ------------------------------------------------------------------------- | --------------------------------- | -------- | ---------------------- | -------------------------------- |
| eager (rebalance.md)                                                      | 77.7 · 84.9 · 81.3                | 81.3     | 8.8%                   | 2,280 · 2,078 · 2,173            |
| coop                                                                      | 81.0 · 90.4 · 86.3                | 86.3     | 10.9%                  | 2,188 · 1,932 · 2,043            |
| coop2                                                                     | 81.7 · 87.1 · 92.1                | 87.1     | 11.9%                  | 2,165 · 2,012 · 1,913            |
| 참고: 4a Y v5000 hybrid 20s 2인스턴스 c3 ([saturation.md](saturation.md)) | 89.5~95.0 (중앙값 90.6)           | 90.6     | 6.1%                   | 1,864~1,972 (중앙값 1,936)       |

- eager와 coop 중앙값 차 5.0s = eager 중앙값의 6.2%, coop2와는 5.9s = 7.2%. 세 쪽 범위가 81.0~84.9s에서 겹친다.
- saturation.md는 같은 Y 상태 c6 처리량 2,037~2,706을 들어 실행 간 편차를 15~25%로 적었다.

### coop2 결과 전체 (`RAW=bench/rebalance/raw-coop2 python3 bench/rebalance/analyze.py`)

#### 시나리오별 요약 (3회 나란히, S0 대비)

| 시나리오 | 회차 수 | chunk_log 행                | 누락/중복/순서 오류                              | 오탐/트립                   | LATE            | [dedup] 줄 합      | 기동 → 마지막 처리 s | S0 중앙값(87.1s) 대비 s | 전체 처리 멈춤 최장 s (이벤트 −10~+120s) | 파티션 멈춤 (b) 최장 s | drop queues 줄 | gap timeout 줄 |
| -------- | ------- | --------------------------- | ------------------------------------------------ | --------------------------- | --------------- | ------------------ | -------------------- | ----------------------- | ---------------------------------------- | ---------------------- | -------------- | -------------- |
| S0       | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 201 · 200 · 200 | 0 · 0 · 0          | 81.7 · 87.1 · 92.1   | -5.5 · +0.0 · +5.0      | 0.03 · 0.02 · 0.03                       | 0.05 · 0.05 · 0.04     | 0 · 0 · 0      | 0 · 0 · 0      |
| OUT      | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 200 | 4040 · 3745 · 3616 | 91.6 · 104.2 · 107.8 | +4.5 · +17.0 · +20.6    | 0.04 · 0.02 · 0.04                       | 6.37 · 8.04 · 7.10     | 3 · 3 · 3      | 0 · 0 · 0      |
| TERM     | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 201 | 4275 · 4274 · 4175 | 91.1 · 102.5 · 107.6 | +4.0 · +15.3 · +20.5    | 0.48 · 0.59 · 0.61                       | 10.44 · 9.78 · 10.14   | 3 · 3 · 3      | 0 · 0 · 0      |
| KILL     | 3       | 161,894 · 161,894 · 161,894 | 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% · 0.0%/0.0%/0.0% | 7/99.9% · 7/99.9% · 7/99.9% | 200 · 200 · 200 | 4186 · 4261 · 4917 | 97.7 · 106.8 · 112.4 | +10.6 · +19.7 · +25.3   | 0.60 · 0.98 · 0.12                       | 17.82 · 19.62 · 19.72  | 0 · 0 · 0      | 0 · 0 · 0      |

#### 실행별: 정확도·상태·포기

| 시나리오 | 회차 | chunk_log 행 | = 161,894 | 누락 / 중복 / 순서 오류 | 오탐 / P / R / 트립         | status                             | gap timeout 줄 | gap watermark 줄 | processed_by별 행         |
| -------- | ---- | ------------ | --------- | ----------------------- | --------------------------- | ---------------------------------- | -------------- | ---------------- | ------------------------- |
| S0       | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161693, 'LATE': 201} | 0              | 201              | v3-a 81,753, v3-b 80,141  |
| S0       | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 80,640, v3-b 81,254  |
| S0       | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 80,640, v3-b 81,254  |
| OUT      | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 112,817, v3-b 49,077 |
| OUT      | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 112,063, v3-b 49,831 |
| OUT      | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 114,808, v3-b 47,086 |
| TERM     | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,168, v3-b 26,726 |
| TERM     | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 135,169, v3-b 26,725 |
| TERM     | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161693, 'LATE': 201} | 0              | 201              | v3-a 135,707, v3-b 26,187 |
| KILL     | r1   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 134,635, v3-b 27,259 |
| KILL     | r2   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 136,483, v3-b 25,411 |
| KILL     | r3   | 161,894      | 같다      | 0.0% / 0.0% / 0.0%      | 7 / 100.0% / 100.0% / 99.9% | {'PROCESSED': 161694, 'LATE': 200} | 0              | 200              | v3-a 134,081, v3-b 27,813 |

#### 실행별: 중복

| 시나리오 | 회차 | [dedup] 줄 (인스턴스별) | 합   | duplicatesSkipped (/admin/stats, 끝날 때 살아 있는 인스턴스) | [dedup] 줄 시각 (이벤트 기준 s) | 재전달 묶음 위치 (인스턴스 파티션 개수 (오프셋))                                                                                   |
| -------- | ---- | ----------------------- | ---- | ------------------------------------------------------------ | ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                  |
| S0       | r2   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                  |
| S0       | r3   | a 0 / b 0               | 0    | a 0, b 0                                                     | –                               | –                                                                                                                                  |
| OUT      | r1   | a 0 / b 4040            | 4040 | a 0, b 4040                                                  | +9.2 ~ +12.4                    | b p3 1,450개 (3187632~3189164, 범위 1,533); b p4 1,326개 (3015362~3016755, 범위 1,394); b p5 1,264개 (3055213~3056551, 범위 1,339) |
| OUT      | r2   | a 0 / b 3745            | 3745 | a 0, b 3745                                                  | +10.0 ~ +14.4                   | b p3 1,501개 (2992207~2993780, 범위 1,574); b p4 1,217개 (2832872~2834148, 범위 1,277); b p5 1,027개 (2872487~2873571, 범위 1,085) |
| OUT      | r3   | a 0 / b 3616            | 3616 | a 0, b 3616                                                  | +11.5 ~ +15.7                   | b p3 1,355개 (3104799~3106224, 범위 1,426); b p4 1,040개 (2938124~2939236, 범위 1,113); b p5 1,221개 (2977621~2978904, 범위 1,284) |
| TERM     | r1   | a 4275 / b 0            | 4275 | a 4275                                                       | +5.7 ~ +11.1                    | a p1 1,421개 (2832055~2833545, 범위 1,491); a p3 1,567개 (2907409~2909056, 범위 1,648); a p4 1,287개 (2753460~2754820, 범위 1,361) |
| TERM     | r2   | a 4274 / b 0            | 4274 | a 4274                                                       | +5.3 ~ +10.2                    | a p1 1,422개 (2938923~2940414, 범위 1,492); a p3 1,566개 (3018873~3020519, 범위 1,647); a p4 1,286개 (2857688~2859047, 범위 1,360) |
| TERM     | r3   | a 4175 / b 0            | 4175 | a 4175                                                       | +5.0 ~ +10.2                    | a p0 1,452개 (3176778~3178309, 범위 1,532); a p3 1,589개 (3129812~3131484, 범위 1,673); a p5 1,134개 (3001738~3002926, 범위 1,189) |
| KILL     | r1   | a 4186 / b 0            | 4186 | a 4186                                                       | +13.5 ~ +17.8                   | a p1 1,334개 (2859034~2860430, 범위 1,397); a p2 1,368개 (2925751~2927164, 범위 1,414); a p4 1,484개 (2779516~2781073, 범위 1,558) |
| KILL     | r2   | a 4261 / b 0            | 4261 | a 4261                                                       | +14.4 ~ +19.8                   | a p0 1,534개 (3092899~3094494, 범위 1,596); a p2 1,542개 (3034516~3036114, 범위 1,599); a p5 1,185개 (2922912~2924161, 범위 1,250) |
| KILL     | r3   | a 4917 / b 0            | 4917 | a 4917                                                       | +12.9 ~ +19.7                   | a p0 1,840개 (3204561~3206479, 범위 1,919); a p2 1,573개 (3144687~3146319, 범위 1,633); a p5 1,504개 (3027840~3029396, 범위 1,557) |

#### 실행별: 이벤트·리밸런스 타임라인 (이벤트 기준 s)

##### S0 r1

- 이벤트: 기동 34.0s 뒤, n_live 50369, 이벤트 시각까지 processed_at 행 51,067.
- app-a: +61.25 revoke telemetry-5; +61.25 revoke telemetry-3; +61.25 revoke telemetry-0; +61.25 [rebalance] revoked [telemetry-5]; +61.25 [rebalance] revoked [telemetry-0]; +61.25 [rebalance] revoked [telemetry-3]
- app-b: +61.25 revoke telemetry-1; +61.24 revoke telemetry-4; +61.24 revoke telemetry-2; +61.25 [rebalance] revoked [telemetry-4]; +61.25 [rebalance] revoked [telemetry-2]; +61.25 [rebalance] revoked [telemetry-1]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +38.96) | v3-a → v3-a       | v3-a 19,351                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +38.96) | v3-b → v3-b       | v3-b 18,164                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +38.96) | v3-b → v3-b       | v3-b 18,869                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +38.96) | v3-a → v3-a       | v3-a 19,402                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +38.96) | v3-b → v3-b       | v3-b 17,455                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.04 (시작 +38.97) | v3-a → v3-a       | v3-a 17,586                 |

##### S0 r2

- 이벤트: 기동 37.4s 뒤, n_live 54213, 이벤트 시각까지 processed_at 행 54,191.
- app-a: +60.76 revoke telemetry-1; +60.76 revoke telemetry-3; +60.76 revoke telemetry-4; +60.76 [rebalance] revoked [telemetry-4]; +60.76 [rebalance] revoked [telemetry-1]; +60.76 [rebalance] revoked [telemetry-3]
- app-b: +60.76 revoke telemetry-2; +60.76 revoke telemetry-0; +60.76 revoke telemetry-5; +60.76 [rebalance] revoked [telemetry-2]; +60.76 [rebalance] revoked [telemetry-5]; +60.76 [rebalance] revoked [telemetry-0]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.03 (시작 +1.27) | v3-b → v3-b       | v3-b 18,641                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +1.26) | v3-a → v3-a       | v3-a 17,800                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.03 (시작 +1.28) | v3-b → v3-b       | v3-b 18,392                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.03 (시작 +1.27) | v3-a → v3-a       | v3-a 18,844                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.05 (시작 +1.26) | v3-a → v3-a       | v3-a 16,952                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.05 (시작 +1.26) | v3-b → v3-b       | v3-b 17,074                 |

##### S0 r3

- 이벤트: 기동 38.3s 뒤, n_live 50775, 이벤트 시각까지 processed_at 행 51,552.
- app-a: +63.91 revoke telemetry-1; +63.91 revoke telemetry-3; +63.91 revoke telemetry-4; +63.91 [rebalance] revoked [telemetry-1]; +63.91 [rebalance] revoked [telemetry-3]; +63.91 [rebalance] revoked [telemetry-4]
- app-b: +63.91 revoke telemetry-0; +63.91 revoke telemetry-2; +63.91 revoke telemetry-5; +63.91 [rebalance] revoked [telemetry-0]; +63.91 [rebalance] revoked [telemetry-2]; +63.91 [rebalance] revoked [telemetry-5]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.03 (시작 -0.13)  | v3-b → v3-b       | v3-b 19,126                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.03 (시작 -0.13)  | v3-a → v3-a       | v3-a 18,092                 |
| 2      | 0.01 (-0.00 → +0.00)     | v3-b → v3-b       | 0.04 (시작 +22.68) | v3-b → v3-b       | v3-b 18,718                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.03 (시작 +22.68) | v3-a → v3-a       | v3-a 19,303                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 0.04 (시작 -0.15)  | v3-a → v3-a       | v3-a 17,558                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 0.03 (시작 +22.69) | v3-b → v3-b       | v3-b 17,545                 |

##### OUT r1

- 이벤트: 기동 36.9s 뒤, n_live 51042, 이벤트 시각까지 processed_at 행 51,510. event_app_up_b +3.79s (ok)
- app-a: +6.56 revoke telemetry-5; +6.57 drop queues partition=5 chunks=76; +6.57 [rebalance] revoked [telemetry-5]; +6.57 assigned ; +6.57 revoke telemetry-4; +6.57 drop queues partition=4 chunks=69; +6.57 [rebalance] revoked [telemetry-4]; +6.57 assigned ; +6.67 revoke telemetry-3; +6.67 drop queues partition=3 chunks=84; +6.67 [rebalance] revoked [telemetry-3]; +6.67 assigned ; +9.43 assigned ; +9.53 assigned ; +9.71 assigned ; +68.03 revoke telemetry-0; +68.03 revoke telemetry-1; +68.03 revoke telemetry-2; +68.03 [rebalance] revoked [telemetry-0]; +68.03 [rebalance] revoked [telemetry-1]; +68.03 [rebalance] revoked [telemetry-2]
- app-b: +5.67 assigned ; +5.67 assigned ; +5.67 assigned ; +8.66 assigned telemetry-5; +8.66 assigned telemetry-4; +8.66 assigned telemetry-3; +68.04 revoke telemetry-5; +68.04 revoke telemetry-4; +68.04 revoke telemetry-3; +68.04 [rebalance] revoked [telemetry-5]; +68.04 [rebalance] revoked [telemetry-3]; +68.04 [rebalance] revoked [telemetry-4]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 1.71 (-0.50 → +1.21)     | v3-a → v3-a       | 1.71 (시작 -0.50) | v3-a → v3-a       | v3-a 19,387                 |
| 1      | 1.85 (-0.58 → +1.26)     | v3-a → v3-a       | 1.85 (시작 -0.58) | v3-a → v3-a       | v3-a 18,294                 |
| 2      | 1.76 (-0.58 → +1.18)     | v3-a → v3-a       | 1.76 (시작 -0.58) | v3-a → v3-a       | v3-a 18,964                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 6.27 (시작 +6.15) | v3-a → v3-b       | v3-a 1,605, v3-b 17,541     |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 6.37 (시작 +5.83) | v3-a → v3-b       | v3-a 1,528, v3-b 15,760     |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 6.21 (시작 +5.94) | v3-a → v3-b       | v3-a 1,529, v3-b 15,776     |

##### OUT r2

- 이벤트: 기동 40.5s 뒤, n_live 50490, 이벤트 시각까지 processed_at 행 49,478. event_app_up_b +4.71s (ok)
- app-a: +6.54 revoke telemetry-3; +6.54 drop queues partition=3 chunks=74; +6.54 [rebalance] revoked [telemetry-3]; +6.54 assigned ; +6.62 revoke telemetry-4; +6.62 drop queues partition=4 chunks=61; +6.62 [rebalance] revoked [telemetry-4]; +6.62 assigned ; +6.71 revoke telemetry-5; +6.71 drop queues partition=5 chunks=59; +6.71 [rebalance] revoked [telemetry-5]; +6.71 assigned ; +10.01 assigned ; +10.44 assigned ; +10.54 assigned ; +76.83 revoke telemetry-1; +76.83 revoke telemetry-0; +76.83 revoke telemetry-2; +76.83 [rebalance] revoked [telemetry-0]; +76.83 [rebalance] revoked [telemetry-2]; +76.83 [rebalance] revoked [telemetry-1]
- app-b: +6.02 assigned ; +6.02 assigned ; +6.02 assigned ; +9.44 assigned telemetry-4; +9.44 assigned telemetry-3; +9.44 assigned telemetry-5; +76.84 revoke telemetry-3; +76.84 revoke telemetry-5; +76.84 revoke telemetry-4; +76.84 [rebalance] revoked [telemetry-3]; +76.84 [rebalance] revoked [telemetry-5]; +76.84 [rebalance] revoked [telemetry-4]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.09 (시작 +0.80) | v3-a → v3-a       | v3-a 19,731                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.30 (시작 +0.82) | v3-a → v3-a       | v3-a 18,648                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.24 (시작 +0.95) | v3-a → v3-a       | v3-a 19,357                 |
| 3      | 0.97 (-0.16 → +0.80)     | v3-a → v3-a       | 8.04 (시작 +6.33) | v3-a → v3-b       | v3-a 1,570, v3-b 17,853     |
| 4      | 1.08 (-0.25 → +0.83)     | v3-a → v3-a       | 7.30 (시작 +6.54) | v3-a → v3-b       | v3-a 1,660, v3-b 15,960     |
| 5      | 1.07 (-0.12 → +0.95)     | v3-a → v3-a       | 7.00 (시작 +6.55) | v3-a → v3-b       | v3-a 1,619, v3-b 16,018     |

##### OUT r3

- 이벤트: 기동 44.0s 뒤, n_live 52299, 이벤트 시각까지 processed_at 행 52,484. event_app_up_b +4.78s (ok)
- app-a: +9.38 revoke telemetry-5; +9.38 drop queues partition=5 chunks=64; +9.38 [rebalance] revoked [telemetry-5]; +9.38 assigned ; +9.40 revoke telemetry-3; +9.40 drop queues partition=3 chunks=72; +9.40 [rebalance] revoked [telemetry-3]; +9.40 assigned ; +9.74 revoke telemetry-4; +9.74 drop queues partition=4 chunks=74; +9.74 [rebalance] revoked [telemetry-4]; +9.74 assigned ; +11.76 assigned ; +11.76 assigned ; +12.34 assigned ; +73.21 revoke telemetry-2; +73.21 revoke telemetry-0; +73.21 revoke telemetry-1; +73.21 [rebalance] revoked [telemetry-2]; +73.21 [rebalance] revoked [telemetry-1]; +73.21 [rebalance] revoked [telemetry-0]
- app-b: +8.61 assigned ; +8.61 assigned ; +8.61 assigned ; +10.96 assigned telemetry-5; +10.96 assigned telemetry-4; +10.96 assigned telemetry-3; +73.21 revoke telemetry-3; +73.21 revoke telemetry-4; +73.21 revoke telemetry-5; +73.21 [rebalance] revoked [telemetry-3]; +73.21 [rebalance] revoked [telemetry-4]; +73.21 [rebalance] revoked [telemetry-5]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s   | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ----------------- | ----------------- | --------------------------- |
| 0      | 1.61 (-1.42 → +0.19)     | v3-a → v3-a       | 1.61 (시작 -1.42) | v3-a → v3-a       | v3-a 19,388                 |
| 1      | 1.85 (-1.30 → +0.55)     | v3-a → v3-a       | 1.85 (시작 -1.30) | v3-a → v3-a       | v3-a 18,297                 |
| 2      | 1.72 (-1.44 → +0.29)     | v3-a → v3-a       | 1.72 (시작 -1.44) | v3-a → v3-a       | v3-a 18,964                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 7.10 (시작 +8.65) | v3-a → v3-b       | v3-a 1,889, v3-b 16,871     |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 6.54 (시작 +8.01) | v3-a → v3-b       | v3-a 1,919, v3-b 15,113     |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 6.49 (시작 +8.49) | v3-a → v3-b       | v3-a 1,867, v3-b 15,102     |

##### TERM r1

- 이벤트: 기동 34.3s 뒤, n_live 51130, 이벤트 시각까지 processed_at 행 52,084. event_signal TERM pid=74750; event_b_exited +0.76s
- app-a: +3.97 assigned telemetry-1; +4.11 assigned telemetry-4; +4.11 assigned telemetry-3; +66.62 revoke telemetry-4, telemetry-5; +66.62 revoke telemetry-0, telemetry-1; +66.62 revoke telemetry-2, telemetry-3; +66.62 [rebalance] revoked [telemetry-0, telemetry-1]; +66.62 [rebalance] revoked [telemetry-4, telemetry-5]; +66.62 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: +0.42 revoke telemetry-1; +0.43 drop queues partition=1 chunks=71; +0.43 [rebalance] revoked [telemetry-1]; +0.49 revoke telemetry-4; +0.49 drop queues partition=4 chunks=75; +0.49 [rebalance] revoked [telemetry-4]; +0.67 revoke telemetry-3; +0.67 drop queues partition=3 chunks=82; +0.67 [rebalance] revoked [telemetry-3]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.43 (시작 +24.40) | v3-a → v3-a       | v3-a 19,100                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.61 (시작 +0.42)  | v3-b → v3-a       | v3-a 17,796, v3-b 183       |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.56 (시작 +29.21) | v3-a → v3-a       | v3-a 18,720                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 10.44 (시작 +0.67) | v3-b → v3-a       | v3-a 18,987, v3-b 315       |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.85 (시작 +0.48)  | v3-b → v3-a       | v3-a 17,131, v3-b 204       |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.49 (시작 +43.44) | v3-a → v3-a       | v3-a 17,374                 |

##### TERM r2

- 이벤트: 기동 37.5s 뒤, n_live 50130, 이벤트 시각까지 processed_at 행 51,898. event_signal TERM pid=78009; event_b_exited +1.08s
- app-a: +3.71 assigned telemetry-1; +3.71 assigned telemetry-4; +3.81 assigned telemetry-3; +74.61 revoke telemetry-2, telemetry-3; +74.61 revoke telemetry-0, telemetry-1; +74.61 revoke telemetry-4, telemetry-5; +74.61 [rebalance] revoked [telemetry-2, telemetry-3]; +74.61 [rebalance] revoked [telemetry-0, telemetry-1]; +74.61 [rebalance] revoked [telemetry-4, telemetry-5]
- app-b: +0.41 revoke telemetry-3; +0.41 drop queues partition=3 chunks=82; +0.41 [rebalance] revoked [telemetry-3]; +0.52 revoke telemetry-4; +0.52 drop queues partition=4 chunks=75; +0.52 [rebalance] revoked [telemetry-4]; +0.90 revoke telemetry-1; +0.90 drop queues partition=1 chunks=71; +0.90 [rebalance] revoked [telemetry-1]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.57 (시작 +10.79) | v3-a → v3-a       | v3-a 19,146                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.35 (시작 +0.90)  | v3-b → v3-a       | v3-a 17,795, v3-b 359       |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.68 (시작 +26.10) | v3-a → v3-a       | v3-a 18,751                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 9.78 (시작 +0.41)  | v3-b → v3-a       | v3-a 18,988, v3-b 180       |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 8.60 (시작 +0.51)  | v3-b → v3-a       | v3-a 17,132, v3-b 217       |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.64 (시작 +23.62) | v3-a → v3-a       | v3-a 17,428                 |

##### TERM r3

- 이벤트: 기동 39.0s 뒤, n_live 50664, 이벤트 시각까지 processed_at 행 50,922. event_signal TERM pid=81137; event_b_exited +1.19s
- app-a: +2.78 assigned telemetry-0; +2.81 assigned telemetry-3; +2.84 assigned telemetry-5; +77.56 revoke telemetry-2, telemetry-3; +77.56 revoke telemetry-4, telemetry-5; +77.56 revoke telemetry-0, telemetry-1; +77.57 [rebalance] revoked [telemetry-4, telemetry-5]; +77.57 [rebalance] revoked [telemetry-2, telemetry-3]; +77.57 [rebalance] revoked [telemetry-0, telemetry-1]
- app-b: +0.06 revoke telemetry-3; +0.07 drop queues partition=3 chunks=85; +0.07 [rebalance] revoked [telemetry-3]; +1.00 revoke telemetry-0; +1.00 drop queues partition=0 chunks=81; +1.00 [rebalance] revoked [telemetry-0]; +1.06 revoke telemetry-5; +1.06 drop queues partition=5 chunks=56; +1.06 [rebalance] revoked [telemetry-5]

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 7.68 (시작 +1.00)  | v3-b → v3-a       | v3-a 18,901, v3-b 367       |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.56 (시작 +30.16) | v3-a → v3-a       | v3-a 18,214                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.80 (시작 +32.49) | v3-a → v3-a       | v3-a 18,879                 |
| 3      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 10.14 (시작 +0.06) | v3-b → v3-a       | v3-a 19,490, v3-b 21        |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 2.14 (시작 +23.89) | v3-a → v3-a       | v3-a 17,526                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 7.38 (시작 +1.06)  | v3-b → v3-a       | v3-a 17,175, v3-b 399       |

##### KILL r1

- 이벤트: 기동 36.2s 뒤, n_live 53595, 이벤트 시각까지 processed_at 행 54,372. event_signal KILL pid=75499; event_b_exited +0.13s
- app-a: +11.38 assigned telemetry-1; +11.57 assigned telemetry-4; +12.23 assigned telemetry-2; +53.37 stall partition=5 2530ms; +57.57 stall partition=5 2504ms; +74.45 revoke telemetry-2, telemetry-3; +74.45 revoke telemetry-4, telemetry-5; +74.45 revoke telemetry-0, telemetry-1; +74.45 [rebalance] revoked [telemetry-2, telemetry-3]; +74.45 [rebalance] revoked [telemetry-4, telemetry-5]; +74.45 [rebalance] revoked [telemetry-0, telemetry-1]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.59 (시작 +21.39) | v3-a → v3-a       | v3-a 18,725                 |
| 1      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 17.65 (시작 +0.00) | v3-b → v3-a       | v3-a 17,620, v3-b 3         |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 17.82 (시작 +0.00) | v3-b → v3-a       | v3-a 18,328, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.49 (시작 +29.23) | v3-a → v3-a       | v3-a 18,853                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 17.11 (시작 +0.00) | v3-b → v3-a       | v3-a 16,934, v3-b 1         |
| 5      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.68 (시작 +32.43) | v3-a → v3-a       | v3-a 17,056                 |

##### KILL r2

- 이벤트: 기동 37.8s 뒤, n_live 50010, 이벤트 시각까지 processed_at 행 50,872. event_signal KILL pid=78781; event_b_exited +0.13s
- app-a: +12.89 assigned telemetry-0; +12.96 assigned telemetry-2; +13.07 assigned telemetry-5; +81.54 revoke telemetry-2, telemetry-3; +81.54 revoke telemetry-0, telemetry-1; +81.54 revoke telemetry-4, telemetry-5; +81.54 [rebalance] revoked [telemetry-4, telemetry-5]; +81.54 [rebalance] revoked [telemetry-2, telemetry-3]; +81.54 [rebalance] revoked [telemetry-0, telemetry-1]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 19.62 (시작 +0.00) | v3-b → v3-a       | v3-a 19,346, v3-b 2         |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.79 (시작 +43.80) | v3-a → v3-a       | v3-a 18,190                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.20 (시작 +0.00) | v3-b → v3-a       | v3-a 18,856, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.76 (시작 +37.76) | v3-a → v3-a       | v3-a 19,389                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.63 (시작 +32.25) | v3-a → v3-a       | v3-a 17,595                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.09 (시작 +0.00) | v3-b → v3-a       | v3-a 17,641, v3-b 1         |

##### KILL r3

- 이벤트: 기동 42.8s 뒤, n_live 54098, 이벤트 시각까지 processed_at 행 55,526. event_signal KILL pid=81955; event_b_exited +0.13s
- app-a: +11.79 assigned telemetry-0; +11.97 assigned telemetry-5; +12.16 assigned telemetry-2; +81.54 revoke telemetry-4, telemetry-5; +81.54 revoke telemetry-0, telemetry-1; +81.54 revoke telemetry-2, telemetry-3; +81.54 [rebalance] revoked [telemetry-4, telemetry-5]; +81.54 [rebalance] revoked [telemetry-0, telemetry-1]; +81.54 [rebalance] revoked [telemetry-2, telemetry-3]
- app-b: 이벤트 −10~+120s 안 줄 없음

| 파티션 | 멈춤 (a) s (마지막 → 첫) | (a) 처리 인스턴스 | 멈춤 (b) 최장 s    | (b) 처리 인스턴스 | 이벤트 뒤 processed_by별 행 |
| ------ | ------------------------ | ----------------- | ------------------ | ----------------- | --------------------------- |
| 0      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 18.76 (시작 +0.00) | v3-b → v3-a       | v3-a 18,513, v3-b 2         |
| 1      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.68 (시작 +40.03) | v3-a → v3-a       | v3-a 17,504                 |
| 2      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 19.72 (시작 +0.00) | v3-b → v3-a       | v3-a 18,123, v3-b 2         |
| 3      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.63 (시작 +25.34) | v3-a → v3-a       | v3-a 18,567                 |
| 4      | 0.00 (-0.00 → +0.00)     | v3-a → v3-a       | 1.96 (시작 +33.91) | v3-a → v3-a       | v3-a 16,850                 |
| 5      | 0.00 (-0.00 → +0.00)     | v3-b → v3-b       | 17.64 (시작 +0.00) | v3-b → v3-a       | v3-a 16,805, v3-b 2         |

#### 실행별: 전체 처리 멈춤·10초 구간 처리량·끝까지 걸린 시간

| 시나리오 | 회차 | 전체 처리 멈춤 최장 s (이벤트 기준 시작) | 기동 → 첫 처리 s | 기동 → 마지막 처리 s | S0 중앙값 대비 s | 10초 구간 처리 묶음 (기동 기준, 굵게 = 이벤트가 든 구간)                                                                                        |
| -------- | ---- | ---------------------------------------- | ---------------- | -------------------- | ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | 0.03 (시작 +38.97)                       | 6.89             | 81.7                 | -5.5             | 0s 2,957, 10s 14,790, 20s 24,437, **30s 23,976**, 40s 23,033, 50s 24,456, 60s 23,609, 70s 21,542, 80s 3,094                                     |
| S0       | r2   | 0.02 (시작 +1.28)                        | 6.64             | 87.1                 | +0.0             | 0s 1,625, 10s 14,313, 20s 21,617, **30s 22,170**, 40s 22,700, 50s 19,893, 60s 21,968, 70s 22,328, 80s 15,280                                    |
| S0       | r3   | 0.03 (시작 -0.13)                        | 7.45             | 92.1                 | +5.0             | 0s 1,541, 10s 12,096, 20s 20,088, **30s 20,842**, 40s 20,970, 50s 20,718, 60s 20,876, 70s 20,383, 80s 20,885, 90s 3,495                         |
| OUT      | r1   | 0.04 (시작 +1.36)                        | 6.05             | 91.6                 | +4.5             | 0s 3,347, 10s 14,232, 20s 19,911, **30s 17,668**, 40s 13,546, 50s 19,758, 60s 23,796, 70s 24,582, 80s 23,392, 90s 1,662                         |
| OUT      | r2   | 0.02 (시작 +1.27)                        | 6.89             | 104.2                | +17.0            | 0s 1,834, 10s 11,412, 20s 16,984, 30s 18,261, **40s 13,525**, 50s 11,979, 60s 18,647, 70s 21,485, 80s 21,323, 90s 20,361, 100s 6,083            |
| OUT      | r3   | 0.04 (시작 +15.09)                       | 6.09             | 107.8                | +20.6            | 0s 2,621, 10s 10,657, 20s 15,548, 30s 16,722, **40s 13,803**, 50s 11,384, 60s 16,892, 70s 18,730, 80s 20,757, 90s 20,797, 100s 13,983           |
| TERM     | r1   | 0.48 (시작 +6.44)                        | 6.92             | 91.1                 | +4.0             | 0s 2,731, 10s 15,834, 20s 24,754, **30s 20,311**, 40s 15,533, 50s 20,322, 60s 20,198, 70s 20,468, 80s 20,192, 90s 1,551                         |
| TERM     | r2   | 0.59 (시작 +6.34)                        | 6.83             | 102.5                | +15.3            | 0s 2,122, 10s 12,695, 20s 20,855, **30s 20,462**, 40s 13,982, 50s 17,491, 60s 17,387, 70s 17,601, 80s 17,964, 90s 17,517, 100s 3,818            |
| TERM     | r3   | 0.61 (시작 +5.92)                        | 7.13             | 107.6                | +20.5            | 0s 1,358, 10s 11,820, 20s 18,190, **30s 21,452**, 40s 12,518, 50s 16,420, 60s 16,643, 70s 16,733, 80s 17,303, 90s 17,552, 100s 11,905           |
| KILL     | r1   | 0.60 (시작 +14.23)                       | 7.17             | 97.7                 | +10.6            | 0s 1,964, 10s 15,568, 20s 23,514, **30s 20,432**, 40s 17,135, 50s 14,701, 60s 18,738, 70s 18,685, 80s 18,116, 90s 13,041                        |
| KILL     | r2   | 0.98 (시작 +15.25)                       | 7.02             | 106.8                | +19.7            | 0s 1,353, 10s 12,955, 20s 20,113, **30s 19,872**, 40s 17,313, 50s 11,721, 60s 16,595, 70s 16,887, 80s 16,883, 90s 17,904, 100s 10,298           |
| KILL     | r3   | 0.12 (시작 +16.98)                       | 7.51             | 112.4                | +25.3            | 0s 579, 10s 11,451, 20s 17,144, 30s 19,909, **40s 17,380**, 50s 11,065, 60s 16,046, 70s 16,663, 80s 15,927, 90s 16,202, 100s 16,135, 110s 3,393 |

#### 실행별: 재정렬 버퍼·기타 로그

| 시나리오 | 회차 | drop queues 줄 | drop queues 시각·내용                                                                                                           | stall 줄  | stall 시각                                                           | gap 포기 줄 (이벤트 뒤 30s 안) | [rebalance] revoked 줄 | [rebalance] lost 줄 | [commit] rejected 줄 |
| -------- | ---- | -------------- | ------------------------------------------------------------------------------------------------------------------------------- | --------- | -------------------------------------------------------------------- | ------------------------------ | ---------------------- | ------------------- | -------------------- |
| S0       | r1   | a 0 / b 0      | –                                                                                                                               | a 0 / b 0 | –                                                                    | a 57 / b 59                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| S0       | r2   | a 0 / b 0      | –                                                                                                                               | a 0 / b 0 | –                                                                    | a 62 / b 48                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| S0       | r3   | a 0 / b 0      | –                                                                                                                               | a 0 / b 0 | –                                                                    | a 59 / b 48                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r1   | a 3 / b 0      | a +6.57 drop queues partition=5 chunks=76; a +6.57 drop queues partition=4 chunks=69; a +6.67 drop queues partition=3 chunks=84 | a 0 / b 0 | –                                                                    | a 48 / b 53                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r2   | a 3 / b 0      | a +6.54 drop queues partition=3 chunks=74; a +6.62 drop queues partition=4 chunks=61; a +6.71 drop queues partition=5 chunks=59 | a 0 / b 0 | –                                                                    | a 48 / b 48                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| OUT      | r3   | a 3 / b 0      | a +9.38 drop queues partition=5 chunks=64; a +9.40 drop queues partition=3 chunks=72; a +9.74 drop queues partition=4 chunks=74 | a 0 / b 0 | –                                                                    | a 51 / b 48                    | a 6 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r1   | a 0 / b 3      | b +0.43 drop queues partition=1 chunks=71; b +0.49 drop queues partition=4 chunks=75; b +0.67 drop queues partition=3 chunks=82 | a 0 / b 0 | –                                                                    | a 107 / b 0                    | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r2   | a 0 / b 3      | b +0.41 drop queues partition=3 chunks=82; b +0.52 drop queues partition=4 chunks=75; b +0.90 drop queues partition=1 chunks=71 | a 0 / b 0 | –                                                                    | a 98 / b 0                     | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| TERM     | r3   | a 0 / b 3      | b +0.07 drop queues partition=3 chunks=85; b +1.00 drop queues partition=0 chunks=81; b +1.06 drop queues partition=5 chunks=56 | a 0 / b 0 | –                                                                    | a 83 / b 0                     | a 3 / b 3              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r1   | a 0 / b 0      | –                                                                                                                               | a 2 / b 0 | a +53.37 stall partition=5 2530ms; a +57.57 stall partition=5 2504ms | a 83 / b 0                     | a 3 / b 0              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r2   | a 0 / b 0      | –                                                                                                                               | a 0 / b 0 | –                                                                    | a 71 / b 0                     | a 3 / b 0              | a 0 / b 0           | a 0 / b 0            |
| KILL     | r3   | a 0 / b 0      | –                                                                                                                               | a 0 / b 0 | –                                                                    | a 73 / b 0                     | a 3 / b 0              | a 0 / b 0           | a 0 / b 0            |

#### 실행별: [reorder] rebalance 줄 (계속 맡는 파티션의 gap 대기 보정)

| 시나리오 | 회차 | 인스턴스 | 줄  | 이벤트 기준 시각 · 파티션 · 보정 ms · 밀린 차량 수                                                                                    |
| -------- | ---- | -------- | --- | ------------------------------------------------------------------------------------------------------------------------------------- |
| S0       | r1   | a        | 0   | –                                                                                                                                     |
| S0       | r1   | b        | 0   | –                                                                                                                                     |
| S0       | r2   | a        | 0   | –                                                                                                                                     |
| S0       | r2   | b        | 0   | –                                                                                                                                     |
| S0       | r3   | a        | 0   | –                                                                                                                                     |
| S0       | r3   | b        | 0   | –                                                                                                                                     |
| OUT      | r1   | a        | 6   | +6.57 p2 23ms 차량 44; +6.57 p1 5ms 차량 45; +6.67 p0 3ms 차량 62; +9.43 p2 8ms 차량 43; +9.53 p1 4ms 차량 39; +9.71 p0 9ms 차량 54   |
| OUT      | r1   | b        | 0   | –                                                                                                                                     |
| OUT      | r2   | a        | 6   | +6.54 p0 4ms 차량 65; +6.62 p1 5ms 차량 60; +6.71 p2 2ms 차량 49; +10.01 p0 3ms 차량 50; +10.44 p2 5ms 차량 44; +10.54 p1 5ms 차량 51 |
| OUT      | r2   | b        | 0   | –                                                                                                                                     |
| OUT      | r3   | a        | 6   | +9.38 p2 6ms 차량 44; +9.40 p0 5ms 차량 49; +9.74 p1 4ms 차량 50; +11.76 p0 3ms 차량 55; +11.76 p2 3ms 차량 53; +12.34 p1 4ms 차량 43 |
| OUT      | r3   | b        | 0   | –                                                                                                                                     |
| TERM     | r1   | a        | 3   | +3.97 p0 6ms 차량 54; +4.11 p5 5ms 차량 52; +4.12 p2 7ms 차량 44                                                                      |
| TERM     | r1   | b        | 0   | –                                                                                                                                     |
| TERM     | r2   | a        | 3   | +3.71 p0 3ms 차량 53; +3.72 p5 4ms 차량 66; +3.81 p2 3ms 차량 50                                                                      |
| TERM     | r2   | b        | 0   | –                                                                                                                                     |
| TERM     | r3   | a        | 3   | +2.78 p1 4ms 차량 59; +2.81 p2 4ms 차량 51; +2.84 p4 3ms 차량 51                                                                      |
| TERM     | r3   | b        | 0   | –                                                                                                                                     |
| KILL     | r1   | a        | 3   | +11.38 p0 3ms 차량 13; +11.57 p5 1ms 차량 35; +12.23 p3 6ms 차량 26                                                                   |
| KILL     | r1   | b        | 0   | –                                                                                                                                     |
| KILL     | r2   | a        | 3   | +12.89 p1 5ms 차량 22; +12.97 p3 8ms 차량 12; +13.07 p4 8ms 차량 25                                                                   |
| KILL     | r2   | b        | 0   | –                                                                                                                                     |
| KILL     | r3   | a        | 3   | +11.79 p1 3ms 차량 8; +11.97 p4 4ms 차량 10; +12.17 p3 3ms 차량 3                                                                     |
| KILL     | r3   | b        | 0   | –                                                                                                                                     |

#### 실행별: 커밋 거절 ([commit] deferred, 스레드별)

| 시나리오 | 회차 | 인스턴스 | Failing OffsetCommit 줄 | [commit] deferred 줄 | 스레드별 줄 수 · 처음~끝 (이벤트 기준 s) · 파티션                                                                                           |
| -------- | ---- | -------- | ----------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| OUT      | r1   | a        | 11                      | 11                   | 0-0 3줄 +5.66~+8.66 ([telemetry-0]); 0-1 4줄 +5.76~+8.58 ([telemetry-1]); 0-2 4줄 +5.71~+8.58 ([telemetry-2])                               |
| OUT      | r2   | a        | 12                      | 12                   | 0-0 4줄 +6.38~+8.56 ([telemetry-0]); 0-1 4줄 +6.01~+8.62 ([telemetry-1], [telemetry-4]); 0-2 4줄 +6.17~+8.72 ([telemetry-2], [telemetry-5]) |
| OUT      | r3   | a        | 8                       | 8                    | 0-0 3줄 +7.94~+10.95 ([telemetry-0]); 0-1 2줄 +8.61~+10.61 ([telemetry-1]); 0-2 3줄 +8.18~+11.18 ([telemetry-2])                            |
| TERM     | r1   | a        | 3                       | 3                    | 0-0 1줄 +3.86~+3.86 ([telemetry-0]); 0-1 1줄 +3.56~+3.56 ([telemetry-2]); 0-2 1줄 +3.95~+3.95 ([telemetry-5])                               |
| TERM     | r2   | a        | 3                       | 3                    | 0-0 1줄 +3.53~+3.53 ([telemetry-0]); 0-1 1줄 +3.47~+3.47 ([telemetry-2]); 0-2 1줄 +3.63~+3.63 ([telemetry-5])                               |
| TERM     | r3   | a        | 3                       | 3                    | 0-0 1줄 +2.62~+2.62 ([telemetry-1]); 0-1 1줄 +2.41~+2.41 ([telemetry-2]); 0-2 1줄 +2.06~+2.06 ([telemetry-4])                               |
| KILL     | r1   | a        | 3                       | 3                    | 0-0 1줄 +11.36~+11.36 ([telemetry-0]); 0-1 1줄 +11.46~+11.46 ([telemetry-3]); 0-2 1줄 +11.57~+11.57 ([telemetry-5])                         |
| KILL     | r2   | a        | 4                       | 4                    | 0-0 1줄 +12.10~+12.10 ([telemetry-1]); 0-1 2줄 +11.64~+12.66 ([telemetry-3]); 0-2 1줄 +12.58~+12.58 ([telemetry-4])                         |
| KILL     | r3   | a        | 3                       | 3                    | 0-0 2줄 +10.73~+11.73 ([telemetry-1]); 0-2 1줄 +11.82~+11.82 ([telemetry-4])                                                                |

#### 실행별: DLQ·vehicle_hold·[infra]·[retry]·[conflict]·WARN/ERROR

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

#### 통계 고정 확인

| 시나리오 | 회차 | 기동 직전 reltuples (chunk_log / vehicle_state / trip_event / vehicle_hold) | autovacuum 되돌림 (이벤트 기준) / 그때 n_live | chunk_log seq + / idx + (처리 구간) | seq 5초 표본당 최대 |
| -------- | ---- | --------------------------------------------------------------------------- | --------------------------------------------- | ----------------------------------- | ------------------- |
| S0       | r1   | -1 / -1 / -1 / -1                                                           | -17.3s / 12803                                | 84 / 160,247                        | 6                   |
| S0       | r2   | -1 / -1 / -1 / -1                                                           | -19.4s / 11529                                | 84 / 159,723                        | 6                   |
| S0       | r3   | -1 / -1 / -1 / -1                                                           | -18.6s / 12465                                | 96 / 160,001                        | 6                   |
| OUT      | r1   | -1 / -1 / -1 / -1                                                           | -20.8s / 10571                                | 96 / 164,310                        | 6                   |
| OUT      | r2   | -1 / -1 / -1 / -1                                                           | -21.7s / 11188                                | 114 / 164,341                       | 12                  |
| OUT      | r3   | -1 / -1 / -1 / -1                                                           | -25.4s / 10702                                | 108 / 163,526                       | 6                   |
| TERM     | r1   | -1 / -1 / -1 / -1                                                           | -17.3s / 12520                                | 96 / 165,329                        | 6                   |
| TERM     | r2   | -1 / -1 / -1 / -1                                                           | -19.9s / 11993                                | 102 / 165,030                       | 6                   |
| TERM     | r3   | -1 / -1 / -1 / -1                                                           | -19.8s / 11689                                | 114 / 164,952                       | 6                   |
| KILL     | r1   | -1 / -1 / -1 / -1                                                           | -19.1s / 12361                                | 102 / 165,179                       | 6                   |
| KILL     | r2   | -1 / -1 / -1 / -1                                                           | -19.4s / 11133                                | 114 / 164,818                       | 6                   |
| KILL     | r3   | -1 / -1 / -1 / -1                                                           | -22.8s / 10787                                | 120 / 165,547                       | 12                  |

### 관찰 (coop2)

1. **정확도**: 12실행 모두 chunk_log 161,894행, 누락·중복·순서 오류 0.0%, 오탐 7, 트립 99.9%, LATE 200~201, gap timeout 포기 0. DLQ·vehicle_hold·`[infra]`·`[retry]`·`[conflict]`·`[commit] rejected`·`[rebalance] lost` 0, WARN/ERROR 없음, 끝 LAG 0.
2. **재시도 줄**: `Seeking to offset`·`Record in retry` 12실행 모두 0 (coop OUT 7~11, TERM 2~3, KILL 2~3).
3. **`[commit] deferred`**: v3-a에서만. OUT 11 / 12 / 8, TERM 3 / 3 / 3, KILL 3 / 4 / 3. 스레드당 OUT 2~4줄, TERM 1줄, KILL 1~2줄, 같은 스레드 안 줄 간격 약 1초. `Failing OffsetCommit` 줄 수는 모든 실행에서 deferred 줄 수와 같다. 시각은 OUT +5.66~+11.18s, TERM +2.06~+3.95s, KILL +10.73~+12.66s. 파티션은 그 스레드가 계속 맡은 파티션이고, OUT r2에서 2줄(0-1 p4, 0-2 p5)은 반납 전에 처리한 옮겨질 파티션이다.
4. **중복**: `[dedup]` 줄 합 OUT 4,040 / 3,745 / 3,616, TERM 4,275 / 4,274 / 4,175, KILL 4,186 / 4,261 / 4,917. 재전달 파티션 수는 12실행 모두 3(옮겨진 파티션만). coop는 5~6, eager OUT·TERM 6, KILL 3.
5. **옮겨진 파티션 최장 멈춤**: OUT 6.37 / 8.04 / 7.10s (coop 6.66 / 6.60 / 6.78, eager 4.08 / 5.63 / 5.78), TERM 10.44 / 9.78 / 10.14s (coop 9.42 / 8.43 / 8.45, eager 5.43 / 6.41 / 7.28), KILL 17.82 / 19.62 / 19.72s (coop 18.88 / 20.51 / 20.15, eager 46.09 / 47.56 / 48.05).
6. **멈춤 분해 (최장 파티션, 마지막 처리 → 반납 / 반납 → 새 할당 / 새 할당 → 첫 처리)**:
   - OUT: coop2 0.74 / 2.09 / 3.54, 0.21 / 2.89 / 4.94, 0.75 / 1.56 / 4.79. coop 1.56 / 2.03 / 3.07, 1.02 / 2.36 / 3.22, 1.05 / 2.70 / 3.04. eager 0.28 / 0.01 / 3.80, 1.42 / 0.02 / 4.19, 0.99 / 0.39 / 4.40.
   - TERM (반납 = v3-b 종료 반납, 마지막 처리 → 반납 0.00): coop2 3.44 / 7.00, 3.40 / 6.38, 2.75 / 7.39. coop 2.92 / 6.49, 2.50 / 5.92, 1.77 / 6.68. eager 1.23 / 4.20, 2.80 / 3.61, 3.24 / 4.05.
   - KILL (마지막 처리 → 새 할당 / 새 할당 → 첫 처리): coop2 12.23 / 5.59, 12.88 / 6.74, 12.16 / 7.56. coop 12.80 / 6.08, 14.71 / 5.80, 13.81 / 6.33. eager 44.67 / 1.42, 45.91 / 1.66, 46.20 / 1.85.
7. **전체 처리 최장 멈춤 (이벤트 −10~+120s)**: OUT 0.04 / 0.02 / 0.04s (coop 3.98 / 1.09 / 2.15, eager 2.39 / 2.15 / 2.61), TERM 0.48 / 0.59 / 0.61s (coop 0.52~0.62, eager 2.12~2.34), KILL 0.60 / 0.98 / 0.12s (coop 0.02~0.61, eager 16.66~18.17). S0 0.02~0.03s.
8. **재배정 시각 (이벤트 기준)**: OUT +8.7 / +9.4 / +11.0s, TERM +2.8~+4.1s, KILL +11.4~+13.1s.
9. **끝나는 시간**: S0 81.7 / 87.1 / 92.1s, 중앙값 87.1s. coop2 S0 중앙값 대비 OUT +4.5 / +17.0 / +20.6s, TERM +4.0 / +15.3 / +20.5s, KILL +10.6 / +19.7 / +25.3s (coop +7.6~+15.5, +10.9~+19.3, +11.0~+15.7; eager +6.9~+16.8, +11.3~+17.9, +25.7~+30.6).
10. **drop queues·`[reorder] rebalance`**: drop queues OUT 3줄(v3-a p3·p4·p5), TERM 3줄(v3-b가 반납한 3개), KILL 0. `[reorder] rebalance` OUT 6줄, TERM·KILL 3줄 — coop와 같은 수.
11. **stall 줄**: coop2 12실행에서 KILL r1 2줄(v3-a p5, 그 파티션의 마지막 처리 8.66·12.86s 뒤, shifted vehicles 0, 같은 스레드 p4는 그 사이 5,223·7,691행). coop OUT r2·r3, check2, 제외한 coop2 OUT-r1, 4b x12 r1·r2의 stall 줄은 같은 모양: 그 스레드가 맡은 두 파티션 중 하나의 processed_at 간격이 2.51~3.70s(오프셋 차 1·2), 그동안 같은 스레드의 다른 파티션 419~729행, 스레드 전체 최장 간격 0.01~0.07s. coop OUT r1은 6줄 모두 인스턴스 전체 처리 간격 3.98s 안이고, 같은 구간 샘플러 표본 간격도 4.48s(docker.csv)·4.98s(java.csv)였다. eager KILL r2의 1줄은 p0 마지막 처리 21.97s 뒤이고, 그 구간 인스턴스 전체 최장 간격 16.85s.
12. **S0**: 위 표. eager·coop·coop2 범위가 겹치고, 실행 간 (최대 − 최소)/중앙값은 8.8~11.9%.
13. **통계 고정**: 다시 돌린 OUT r1 포함 12실행 모두 기동 직전 4개 테이블 reltuples −1, autovacuum 되돌림 이벤트 −25.4~−17.3s(n_live 10,571~12,803), chunk_log seq_scan 5초 표본당 최대 6 또는 12.
14. **회귀**: reg-hyb r1은 hybrid.md r1과 포기·LATE 번호가 같다.

## 해석

### 1. cooperative-sticky는 "남는 쪽은 멈추지 않는다"를 지켰다

eager에서는 인스턴스 하나가 들어오거나 나가도 남는 인스턴스까지 모든 파티션을 내려놓았다. coop2에서는 옮겨지는 3개만 내려놓는다. 그 결과는 이렇다.

- 전체 처리가 멈춘 시간: OUT 2.2~2.6초 → 0.02~0.04초, TERM 2.1~2.3초 → 0.5~0.6초(관찰 coop2-7)
- 재전달(중복): 6개 파티션 약 8천 → 옮겨진 3개 약 4천(관찰 coop2-4)
- 재정렬 버퍼를 버린 파티션: 6개 → 3개(관찰 coop2-10)

session timeout을 45초에서 10초로 줄이자 강제 종료(KILL)의 재배정이 +45초에서 +12초로 당겨졌다. 옮겨진 파티션 멈춤은 46~48초에서 18~20초로, 끝나는 시간은 S0 대비 +26~31초에서 +11~25초로 줄었다(관찰 coop2-5·8·9).
모든 경우에 정확도는 eager와 같다(누락 0, 오탐 7, LATE 200~201, 관찰 coop2-1).

### 2. 대가: 옮겨지는 파티션은 더 오래 멈춘다

옮겨지는 파티션의 최장 멈춤이 eager보다 길다. OUT은 4.1~5.8초에서 6.4~8.0초로, TERM은 5.4~7.3초에서 9.8~10.4초로 늘었다(관찰 coop2-5). 분해하면 두 부분이다(관찰 coop2-6).

- **반납 → 새 할당**: OUT 기준 eager 0.01~0.39초, coop2 1.6~2.9초. cooperative는 1라운드에서 내려놓고 2라운드에서 넘겨주는 2단계라서, 그 사이 약 2초는 어느 쪽도 처리하지 않는다. 프로토콜의 구조적 비용이다.
- **새 할당 → 첫 처리**: TERM 기준 eager 3.6~4.2초, coop2 6.4~7.4초. 새 주인은 커밋 위치부터 약 1.1천~1.6천 묶음을 다시 읽어 걸러내고, 재정렬 대기열을 다시 채운 뒤에야 첫 묶음을 내보낸다. eager에서도 같은 일을 하는데 왜 더 짧은지는 분리하지 못했다.
  그래서 cooperative는 전체 가용성을 얻는 대신 옮겨지는 파티션의 지연을 내준다. 남는 파티션이 많을수록(인스턴스가 많을수록) 이득이 크다.

### 3. 프로토콜을 바꾸자 숨어 있던 버그 세 가지가 드러났다

기존 코드는 "리밸런스하면 모든 파티션 상태가 초기화된다"는 eager의 성질에 기대고 있었다. cooperative에서는 계속 맡는 파티션의 상태가 남으므로 그 전제가 깨진다.

1. **리밸런스로 멈춘 시간이 빈 번호 대기로 세어졌다.** 계속 맡은 파티션의 스레드가 리밸런스 2라운드 동안 약 2초 멈췄다. 정지 보정 기준(2.5초) 미만이라 보정이 안 걸렸고, 재개 직후 108개 차량의 빈 번호가 timeout으로 포기됐다. LATE는 201에서 310, 오탐은 7에서 19, 누락 0.1%가 됐다(조건 check). 리밸런스가 끝나면 계속 맡는 파티션의 멈춘 시간을 기준과 상관없이 빼도록 고쳤다.
2. **정지 보정이 hybrid에서 반쪽이었다.** hybrid의 timeout은 "대기 시작"과 "워터마크 마지막 전진" 중 늦은 쪽부터 센다. 그런데 보정은 대기 시작만 밀었다. 보정할 때 둘 다 밀도록 고쳤다. 그 과정에서 보정이 워터마크 전진보다 늦게 실행되어 방금 찍은 시각을 미래로 미는 문제도 단위 테스트(s)로 찾아 순서를 바꿨다. 정지 경로가 바뀌었지만 DB 정지 회귀(B2-hyb)는 포기·LATE 번호까지 기존과 같았다.
3. **리밸런스 중 커밋이 거절됐다.** cooperative에서는 리밸런스 중에도 처리가 계속되는데, 그때 commitSync가 RebalanceInProgressException을 던진다. 이를 잡지 않아 에러 핸들러가 레코드를 되감고 1초 뒤 다시 처리했다(관찰 3). 단순히 잡기만 하자 이번에는 레코드마다 커밋을 다시 시도했다(3초에 3,058번, 조건 check3). 거절되면 커밋 간격만큼 미루도록 고쳐 스레드당 1초에 1번이 됐다(check4, coop2 실행당 3~12번).

eager에서 4c를 잰 결과만 보면 세 가지 모두 보이지 않았다. 설정 변경이 코드의 전제를 바꾸는지까지 측정으로 확인해야 하는 이유다.

### 4. 정지 보정은 "멈춤"이 아닌 경우에도 걸린다

stall 줄은 대부분 한 스레드가 맡은 두 파티션 중 하나만 2.5~3.7초 처리되지 않을 때 나왔다. 그동안 같은 스레드의 다른 파티션은 419~729행을 처리했다(관찰 coop2-11). 밀린 데이터를 비우는 중에 poll이 한쪽 파티션 레코드로 채워지면서 생기는 것으로 보인다. 4b x12의 stall 줄도 같은 모양이다. 보정의 효과는 timeout이 늦어지는 쪽이라 정확도에는 영향이 없다.
coop OUT r1의 6줄은 다르다. 인스턴스 전체가 3.98초 멈췄고, 같은 구간에 샘플러(docker·ps)도 4.5~5초씩 표본이 비었다. 앱이 아니라 기계 전체가 멈춘 것으로 보인다.

### 5. 측정 조건 보완

reset과 autovacuum 끄기 사이 0.8초에 autoanalyze가 끼어든 실행이 하나 나왔다(OUT r1, 제외). 4a에서 찾은 "빈 테이블 통계" 문제와 같다. autovacuum을 reset 전에 끄고, 기동 직전 reltuples가 −1이 아니면 실행을 멈추도록 bench를 고쳤다. drain.sh에도 같이 적용했다.
S0 끝나는 시간은 세 쪽 범위가 겹치고, 실행 간 편차(8.8~11.9%) 안이다(관찰 coop2-12). cooperative 전환이 리밸런스 없는 정상 처리량을 바꿨다고 볼 근거는 없다.

### 6. 남은 것

- **옮겨지는 파티션의 멈춤(TERM 약 10초)**: 배포 때마다 생긴다. 재시작에서는 정적 멤버십(group.instance.id)으로 리밸런스 자체를 피할 수 있다. 측정하지 않았다.
- **강제 종료 감지(약 12초)**: session timeout을 더 줄이면 GC 등으로 살아 있는 컨슈머가 쫓겨날 위험과 맞바꾼다.
- **새 할당 → 첫 처리가 eager보다 긴 이유(2절)**는 분리하지 못했다.
