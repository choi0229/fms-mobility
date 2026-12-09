# v3 DLQ·차량 보류: 단위 테스트와 장애 주입 측정

묶음 탓 실패(재시도 후 DLQ + 차량 보류), 인프라 장애(파티션째 재시도), 역직렬화 실패를 주입해 격리 범위와 정확도·지연·커밋 위치를 본다. 관찰만 적는다.

## 조건

- 코드: A·B0·B1·B2·C는 HEAD `f600794` (`c2b85e2` DLQ와 차량 보류 + `f600794` DlqProperties 빈 등록). v3-event bootJar를 HEAD로 다시 빌드(23:56)하고
  jar 안 `dlq` 패키지 클래스 5개(DeadLetterReason, FailureClassifier, DeadLetterPublisher, DeadLetterService, VehicleHoldRegistry)와 `FaultInjector`, `KafkaTopicConfig`를 확인했다
  - `c2b85e2` jar는 `DlqProperties` 빈이 없어 기동하지 못했다 (`DeadLetterPublisher required a bean of type DlqProperties`). 측정은 모두 `f600794` jar
- 공통: seed42-v100(100대, 3,248묶음, 정답 이벤트 600), reordered chaos(seed 1), 전송 스레드 8, x10 — `bench/lateness/run.sh`와 같다. v3 설정은 기본값(`v3.dlq.max-attempts=3`, idle-timeout 1500ms, commit-interval 1s)
- 구성: partition = `run.sh v3a na` (`--v3.ordering.mode=partition`), watermark 20s = `run.sh v3b 20s`, hybrid 20s = `run.sh v3h 20s` (gap-timeout 3s)
- `bench/dlq/sweep.sh {A|B|C}`: 실행마다 `RAW_DIR=bench/dlq/raw/{단계}/{구성}/{실행}`,
  DLQ 끝 오프셋 저장 → `run.sh … 1` (`POST_SIM_CMD=bench/dlq/post.sh`, B·C는 `SIM_BG_CMD`) → 결과 행 확인 → postgres pause 해제 확인 → `bench/dlq/dump.sh`
  - `post.sh` (시뮬레이터 종료 뒤 3초, 앱 끄기 전): `/admin/events`, `/admin/stats`, `kafka-consumer-groups --describe --group v3-event`
  - `dump.sh`: chunk_log·앱 로그(`bench/tail/dump.sh`), `v3.vehicle_hold`, 앱 로그의 `[infra]`·`[retry]`·`[dlq]`·`[conflict]`·`[dedup]` 줄과 WARN·ERROR 줄(B1·B2부터),
    `telemetry.dlq`의 실행 전 끝 오프셋 ~ 실행 후 끝 오프셋 메시지(파티션·오프셋·헤더·key)
- A. 묶음 실패 격리: 3구성 × (base 1회 + fault 3회), 회차 바깥 루프(base 3구성 → r1 3구성 → r2 → r3), 23:57~00:18.
  fault = `EXTRA_ARGS="--v3.fault.fail-chunks=car-007#20,car-023#10:2"` (car-007#20 매번 실패, car-023#10 처음 2번 실패). base = fault 없음
- B0. 조용한 구간 pause (`sweep.sh B`, `bench/dlq/raw/B/`): hybrid 20s × 3회 (00:18~00:23). 시뮬레이터 시작 30초 뒤 `docker pause fms-postgres`, 5초 뒤 `docker unpause` (`SIM_BG_CMD`, 시각은 `-bg.log`).
  재생 데이터가 거의 없는 구간에 걸려 B1·B2로 다시 쟀다
- B1. DB 응답 정지, 바쁜 구간 (`sweep.sh B1`, `raw/B1/`): hybrid 20s × 3회 (00:31~00:36). 시뮬레이터 시작 8초 뒤 `docker pause fms-postgres`, 5초 뒤 `docker unpause`
- B2. DB 연결 끊김, 바쁜 구간 (`sweep.sh B2`, `raw/B2/`): hybrid 20s × 3회 (r1 00:36~00:38, r2·r3 00:39~00:42). 시뮬레이터 시작 8초 뒤 `docker stop -t 2 fms-postgres`,
  stop이 끝나고 5초 뒤 `docker start fms-postgres` → `pg_isready`가 성공할 때까지(0.2초 간격, ready) → 컨테이너 health가 healthy가 될 때까지 대기.
  bg.log에 stop·stopped·start·started·ready·healthy 시각. postgres healthcheck는 `pg_isready -U root -d fms`, interval 10s. 데이터는 볼륨(`fms-mobility_postgres_data`)
- B2b. B2와 같은 조건, FailureClassifier 수정 후 (`sweep.sh B2b`, `raw/B2b/`): HEAD `71ec27a`(원인 체인·SQLState 08xxx·57Pxx를 인프라로 분류)로 bootJar를 다시 빌드(00:47:52)하고
  jar 안 `FailureClassifier`에 `MAX_DEPTH = 16`, `isConnectionState`가 있는 것을 확인했다. hybrid 20s × 3회 (00:47~00:53, 첫 실행 앱 기동 00:47:57). B2는 "수정 전"으로 남긴다
- B2c. B2와 같은 조건, 트랜잭션 예외 분류·로그 스택 (`sweep.sh B2c`, `raw/B2c/`): HEAD `60b34c4`(Spring `TransactionException`·Hibernate `TransactionException`을 인프라로 분류, `[retry]`·`[infra]` 줄에 스택).
  bootJar(08:21, gradle up-to-date)의 `FailureClassifier` 바이트코드에 `org/springframework/transaction/TransactionException`·`org/hibernate/TransactionException` instanceof가 있는 것을 확인했다.
  hybrid 20s × 3회 (r1 08:21~08:23, r1 확인 뒤 r2·r3 08:23~08:27). 원인 체인은 앱 로그에서 `[infra]`·`[retry]` 줄 바로 뒤 스택의 첫 줄과 `Caused by:` 줄
- B2d. B2c와 같은 조건, 1회 (`sweep.sh B2d`, `raw/B2d/v3h-20s/r1/`, 08:34~08:37): HEAD `24c3e6e`(`SequenceReorderBuffer.expireGaps` 맨 앞에 `pollReady`)로 bootJar를 다시 빌드(08:34)하고
  jar 안 `expireGaps` 바이트코드에서 `VehicleQueue.pollReady` → `release`가 `skipReason`보다 앞에 있는 것을 확인했다
- B·C 실행 뒤 postgres가 running·unpaused·healthy인지 확인했다(아니면 sweep이 멈춘다). B2는 r1을 먼저 돌려 앱 기동 유지·DLQ 0·정확도가 기준과 같은 것을 확인한 뒤 r2·r3을 돌렸다
- C. 역직렬화 실패: hybrid 20s × 1회 (00:23~00:25). 시뮬레이터 시작 30초 뒤 `kafka-console-producer`로 telemetry 토픽에 `car-050:not-json`(key=car-050, value=`not-json`) 1건
- B·C의 기준은 A의 hybrid 20s base
- 분석: `python3 bench/dlq/analyze.py`

## 정의

- 상태: chunk_log status (PROCESSED·LATE·FAILED·HELD). DLQ 메시지: 실행 전후 끝 오프셋 사이 `telemetry.dlq` 메시지, 이유 = 헤더 `dlq-reason`
- p50·p99(회차별 공통): 앱 `/admin/stats`. 그 밖의 지연: chunk_log processed_at − produced_at (모든 상태 포함)
- 이벤트 비교: `/admin/events`의 (vehicleId, type, occurredAt, geofenceId) 다중집합
- 누락 차이(약, 개) = 누락률 차이 × 600 (결과 행이 소수 1자리 %라 ±0.3개)
- 커밋 LAG: 앱을 끄기 전 컨슈머 그룹 `v3-event`의 telemetry 파티션별 LOG-END-OFFSET − CURRENT-OFFSET

## 단위 테스트

`./gradlew :v3-event:test` 전체 31개 통과, 실패 0 (`24c3e6e` 기준: FailureClassifierTest 9, ChunkHandlerTest 7, FaultInjectorTest 3, SequenceReorderBufferTest 8, VehicleQueueTest 4).
JUnit5 + AssertJ만 쓴다. `ChunkProcessor`·`VehicleHoldRegistry`·`DeadLetterService`는 생성자에 null을 넘긴 하위 클래스로 대신하고, `ProcessingStats`·`FaultInjector`는 실제 객체다.

[ChunkHandlerTest](../../v3-event/src/test/java/com/fms/v3/domain/detection/service/ChunkHandlerTest.java) (`DlqProperties("telemetry.dlq", 3)`)

|     | 테스트                                                                       | 확인 내용                                                                                                                                                                       | 결과 |
| --- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| a   | `묶음_탓_실패는_max_attempts번_시도한_뒤_DLQ로_보내고_차량을_보류한다`       | IllegalStateException: process 3번 → `failed` 1번(원인 예외 전달), 보류 등록, DEAD_LETTERED. 같은 차량 다음 묶음은 process 없이 `held`, 다른 차량은 PROCESSED                   | 통과 |
| b   | `재시도_중_성공하면_PROCESSED이고_DLQ로_보내지_않는다`                       | 1번 실패 후 2번째 성공: PROCESSED, process 2번, `failed`·`held`·보류 없음                                                                                                       | 통과 |
| c   | `인프라_예외는_재시도하지_않고_그대로_던진다`                                | CannotCreateTransactionException, DataAccessResourceFailureException: 같은 예외를 던지고 process 1번, DLQ·보류 없음                                                             | 통과 |
| d   | `충돌_예외는_그대로_던진다`                                                  | DataIntegrityViolationException, ObjectOptimisticLockingFailureException: 같은 예외를 던지고 process 1번, DLQ·보류 없음                                                         | 통과 |
| e   | `보류_중인_차량은_처리하지_않고_held로_보낸다`                               | 보류 차량: process 0번, `held` 1번, DEAD_LETTERED                                                                                                                               | 통과 |
| f   | `원인_체인이_연결_종료인_JpaSystemException은_재시도하지_않고_그대로_던진다` | `JpaSystemException(new RuntimeException(new SQLException("terminating connection", "57P01")))`: 같은 예외를 던지고 process 1번, `failed`·`held`·보류 없음                      | 통과 |
| g   | `롤백_실패를_감싼_JpaSystemException은_재시도하지_않고_그대로_던진다`        | `JpaSystemException(new org.hibernate.TransactionException("Unable to rollback", new SQLException("closed", null)))`: 같은 예외를 던지고 process 1번, `failed`·`held`·보류 없음 | 통과 |

[FailureClassifierTest](../../v3-event/src/test/java/com/fms/v3/domain/detection/dlq/FailureClassifierTest.java)

| 테스트                                                 | 확인 내용                                                                                                                   | 결과 |
| ------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------- | ---- |
| `원인_체인_안의_SQLState_57P01은_인프라다`             | `JpaSystemException(new RuntimeException(new SQLException("x", "57P01")))` → true                                           | 통과 |
| `SQLState_08006은_인프라다`                            | `RuntimeException(SQLException("io", "08006"))` → true                                                                      | 통과 |
| `SQLState_23505_unique_위반은_인프라가_아니다`         | `RuntimeException(SQLException("dup", "23505"))` → false                                                                    | 통과 |
| `원인_없는_IllegalStateException은_인프라가_아니다`    | → false                                                                                                                     | 통과 |
| `SQLState_없는_롤백_실패도_트랜잭션_예외라서_인프라다` | `JpaSystemException(new org.hibernate.TransactionException("Unable to rollback", new SQLException("closed", null)))` → true | 통과 |
| `TransactionSystemException은_인프라다`                | `TransactionSystemException("Could not roll back")` → true                                                                  | 통과 |
| `자기_자신을_원인으로_돌려주는_예외도_끝난다`          | `getCause()`가 자기 자신을 돌려주는 예외 → false, 1초 안에 끝남 (`assertTimeoutPreemptively`)                               | 통과 |
| `서로를_원인으로_가진_예외도_끝난다`                   | a.cause = b, b.cause = a → false, 1초 안에 끝남                                                                             | 통과 |
| `깊이_제한_안쪽의_SQLState만_본다`                     | SQLException(08006)을 15겹 감쌈(깊이 15) → true, 16겹(깊이 16) → false                                                      | 통과 |

`Throwable.getCause()`는 cause가 자기 자신이면 null을 돌려주므로, 자기 참조는 `getCause()`를 덮어쓴 하위 클래스로 만들었다.

[FaultInjectorTest](../../v3-event/src/test/java/com/fms/v3/global/util/FaultInjectorTest.java)

| 테스트                                 | 확인 내용                                                                            | 결과 |
| -------------------------------------- | ------------------------------------------------------------------------------------ | ---- |
| `횟수_없이_지정하면_매번_실패한다`     | `car-1#3`: 5번 모두 IllegalStateException(메시지에 car-1#3). car-1#4, car-2#3은 통과 | 통과 |
| `횟수를_지정하면_그만큼만_실패한다`    | `car-1#3:2`: 처음 2번 실패, 3·4번째 통과                                             | 통과 |
| `비어_있거나_null이면_실패하지_않는다` | 빈 목록, null: 통과                                                                  | 통과 |

[SequenceReorderBufferTest](../../v3-event/src/test/java/com/fms/v3/domain/detection/ordering/SequenceReorderBufferTest.java) (이번에 추가한 2개. 나머지 6개는 hybrid.md)

|     | 테스트                                                               | 확인 내용                                                                                                                                                                                                                                                                                                                | 결과 |
| --- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---- |
| g   | `sequence_처리_실패로_되돌린_묶음은_재전달_없이_onIdle에서_처리된다` | skipByWatermark=false, gap-timeout 1시간. #0 처리 → #1에서 handler가 한 번 `CannotCreateTransactionException` → onChunk가 같은 예외를 던지고 #1 오프셋 미완료, 대기 1. 같은 레코드를 다시 넣지 않고 onIdle만 부르면 #1 처리·오프셋 완료·대기 0. 이어서 #2가 오면 바로 처리·오프셋 완료. handler 호출 순서 #0, #1, #1, #2 | 통과 |
| h   | `hybrid_처리_실패로_되돌린_묶음은_재전달_없이_onIdle에서_처리된다`   | skipByWatermark=true(hybrid)로 g와 같은 시나리오                                                                                                                                                                                                                                                                         | 통과 |

## 결과

정답 이벤트: car-007 6개, car-023 6개, car-050 6개. 묶음: car-007 39개(#0~#38), car-050 31개(#0~#30).

## A. 묶음 실패 격리

### 회차별 공통

| 구성             | 실행 | PROCESSED | LATE | FAILED | HELD | chunk_log | vehicle_hold | DLQ 메시지 | 누락률 | 오탐 | 트립   | p50 ms  | p99 ms | 최대 지연 ms | 완료 대기 ms | 커밋 LAG 합    |
| ---------------- | ---- | --------- | ---- | ------ | ---- | --------- | ------------ | ---------- | ------ | ---- | ------ | ------- | ------ | ------------ | ------------ | -------------- |
| partition (v3-A) | base | 3248      | 0    | 0      | 0    | 3248      | 0            | 0          | 1.0%   | 41   | 87.0%  | 5.2     | 27     | 345          | 78           | 0 (파티션 6개) |
| partition (v3-A) | r1   | 3229      | 0    | 1      | 18   | 3248      | 1            | 19         | 1.7%   | 41   | 86.0%  | 6.0     | 29     | 335          | 73           | 0 (파티션 6개) |
| partition (v3-A) | r2   | 3229      | 0    | 1      | 18   | 3248      | 1            | 19         | 1.7%   | 41   | 86.0%  | 5.4     | 27     | 310          | 78           | 0 (파티션 6개) |
| partition (v3-A) | r3   | 3229      | 0    | 1      | 18   | 3248      | 1            | 19         | 1.7%   | 41   | 86.0%  | 5.2     | 26     | 303          | 70           | 0 (파티션 6개) |
| watermark 20s    | base | 3247      | 1    | 0      | 0    | 3248      | 0            | 0          | 0.0%   | 0    | 100.0% | 2,006.2 | 2,765  | 4,212        | 1,520        | 0 (파티션 6개) |
| watermark 20s    | r1   | 3228      | 1    | 1      | 18   | 3248      | 1            | 19         | 0.7%   | 0    | 99.0%  | 2,007.3 | 2,708  | 4,216        | 1,729        | 0 (파티션 6개) |
| watermark 20s    | r2   | 3228      | 1    | 1      | 18   | 3248      | 1            | 19         | 0.7%   | 0    | 99.0%  | 2,006.9 | 2,703  | 4,217        | 1,661        | 0 (파티션 6개) |
| watermark 20s    | r3   | 3228      | 1    | 1      | 18   | 3248      | 1            | 19         | 0.7%   | 0    | 99.0%  | 2,007.7 | 2,701  | 4,219        | 1,676        | 0 (파티션 6개) |
| hybrid 20s       | base | 3247      | 1    | 0      | 0    | 3248      | 0            | 0          | 0.0%   | 0    | 100.0% | 5.2     | 1,717  | 2,018        | 52           | 0 (파티션 6개) |
| hybrid 20s       | r1   | 3228      | 1    | 1      | 18   | 3248      | 1            | 19         | 0.7%   | 0    | 99.0%  | 6.3     | 1,718  | 2,003        | 75           | 0 (파티션 6개) |
| hybrid 20s       | r2   | 3228      | 1    | 1      | 18   | 3248      | 1            | 19         | 0.7%   | 0    | 99.0%  | 5.2     | 1,718  | 2,009        | 85           | 0 (파티션 6개) |
| hybrid 20s       | r3   | 3228      | 1    | 1      | 18   | 3248      | 1            | 19         | 0.7%   | 0    | 99.0%  | 6.6     | 1,716  | 1,996        | 81           | 0 (파티션 6개) |

### car-007

| 구성             | 실행 | FAILED 번호 | HELD 수 | HELD 번호 | #20보다 큰 번호 중 HELD 아닌 것 | #20보다 작은 번호 중 HELD | DLQ 메시지 (차량 key) | DLQ = chunk_log FAILED + HELD | 탐지 이벤트 수 |
| ---------------- | ---- | ----------- | ------- | --------- | ------------------------------- | ------------------------- | --------------------- | ----------------------------- | -------------- |
| partition (v3-A) | r1   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| partition (v3-A) | r2   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| partition (v3-A) | r3   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| watermark 20s    | r1   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| watermark 20s    | r2   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| watermark 20s    | r3   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| hybrid 20s       | r1   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| hybrid 20s       | r2   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |
| hybrid 20s       | r3   | #20         | 18      | #21~#38   | 없음                            | –                         | FAILED 1 + HELD 18    | 같다                          | 2              |

- partition (v3-A) base(fault 없음)의 car-007 탐지 이벤트 수: 6
- watermark 20s base(fault 없음)의 car-007 탐지 이벤트 수: 6
- hybrid 20s base(fault 없음)의 car-007 탐지 이벤트 수: 6

### car-023#10 (처음 2번 실패)

| 구성             | 실행 | [retry] 줄 | attempt  | chunk_log 상태 | 지연 ms | DLQ 메시지 (car-023) | vehicle_hold (car-023) |
| ---------------- | ---- | ---------- | -------- | -------------- | ------- | -------------------- | ---------------------- |
| partition (v3-A) | r1   | 2          | 1/3, 2/3 | PROCESSED      | 23      | 0                    | 0                      |
| partition (v3-A) | r2   | 2          | 1/3, 2/3 | PROCESSED      | 7       | 0                    | 0                      |
| partition (v3-A) | r3   | 2          | 1/3, 2/3 | PROCESSED      | 20      | 0                    | 0                      |
| watermark 20s    | r1   | 2          | 1/3, 2/3 | PROCESSED      | 2,017   | 0                    | 0                      |
| watermark 20s    | r2   | 2          | 1/3, 2/3 | PROCESSED      | 2,014   | 0                    | 0                      |
| watermark 20s    | r3   | 2          | 1/3, 2/3 | PROCESSED      | 2,010   | 0                    | 0                      |
| hybrid 20s       | r1   | 2          | 1/3, 2/3 | PROCESSED      | 37      | 0                    | 0                      |
| hybrid 20s       | r2   | 2          | 1/3, 2/3 | PROCESSED      | 10      | 0                    | 0                      |
| hybrid 20s       | r3   | 2          | 1/3, 2/3 | PROCESSED      | 16      | 0                    | 0                      |

### car-007을 뺀 99대 탐지 이벤트 (기준 = 같은 구성 base)

| 구성             | 실행 | 이벤트 수 | base 이벤트 수 | base와 | 이 실행에만 | base에만 | 다른 이벤트 (최대 6개) |
| ---------------- | ---- | --------- | -------------- | ------ | ----------- | -------- | ---------------------- |
| partition (v3-A) | r1   | 629       | 629            | 같다   | 0           | 0        | –                      |
| partition (v3-A) | r2   | 629       | 629            | 같다   | 0           | 0        | –                      |
| partition (v3-A) | r3   | 629       | 629            | 같다   | 0           | 0        | –                      |
| watermark 20s    | r1   | 594       | 594            | 같다   | 0           | 0        | –                      |
| watermark 20s    | r2   | 594       | 594            | 같다   | 0           | 0        | –                      |
| watermark 20s    | r3   | 594       | 594            | 같다   | 0           | 0        | –                      |
| hybrid 20s       | r1   | 594       | 594            | 같다   | 0           | 0        | –                      |
| hybrid 20s       | r2   | 594       | 594            | 같다   | 0           | 0        | –                      |
| hybrid 20s       | r3   | 594       | 594            | 같다   | 0           | 0        | –                      |

### car-007과 같은 파티션의 다른 차량 지연

| 구성             | 실행 | 파티션 | 다른 차량 수 | 묶음 수 | p50 ms  | p99 ms | 최대 ms | 다른 파티션 p50 ms | 다른 파티션 p99 ms | 그 파티션 커밋 / 끝 오프셋 |
| ---------------- | ---- | ------ | ------------ | ------- | ------- | ------ | ------- | ------------------ | ------------------ | -------------------------- |
| partition (v3-A) | base | 0      | 18           | 579     | 4.9     | 24     | 345     | 5.3                | 27                 | 77274 / 77274 (LAG 0)      |
| partition (v3-A) | r1   | 0      | 18           | 579     | 5.3     | 27     | 329     | 6.1                | 30                 | 79128 / 79128 (LAG 0)      |
| partition (v3-A) | r2   | 0      | 18           | 579     | 5.0     | 27     | 303     | 5.5                | 27                 | 80982 / 80982 (LAG 0)      |
| partition (v3-A) | r3   | 0      | 18           | 579     | 5.0     | 23     | 292     | 5.2                | 26                 | 82836 / 82836 (LAG 0)      |
| watermark 20s    | base | 0      | 18           | 579     | 2,004.8 | 2,502  | 3,308   | 2,006.4            | 2,803              | 77892 / 77892 (LAG 0)      |
| watermark 20s    | r1   | 0      | 18           | 579     | 2,006.2 | 2,504  | 3,307   | 2,007.8            | 2,799              | 79746 / 79746 (LAG 0)      |
| watermark 20s    | r2   | 0      | 18           | 579     | 2,006.0 | 2,496  | 3,325   | 2,007.1            | 2,798              | 81600 / 81600 (LAG 0)      |
| watermark 20s    | r3   | 0      | 18           | 579     | 2,006.8 | 2,505  | 3,308   | 2,007.9            | 2,801              | 83454 / 83454 (LAG 0)      |
| hybrid 20s       | base | 0      | 18           | 579     | 5.2     | 1,640  | 1,951   | 5.2                | 1,721              | 78510 / 78510 (LAG 0)      |
| hybrid 20s       | r1   | 0      | 18           | 579     | 5.8     | 1,633  | 1,963   | 6.4                | 1,724              | 80364 / 80364 (LAG 0)      |
| hybrid 20s       | r2   | 0      | 18           | 579     | 5.2     | 1,633  | 1,955   | 5.2                | 1,722              | 82218 / 82218 (LAG 0)      |
| hybrid 20s       | r3   | 0      | 18           | 579     | 6.1     | 1,638  | 1,956   | 6.7                | 1,723              | 84072 / 84072 (LAG 0)      |

### 정확도: base와의 차이

| 구성             | 실행 | 누락률      | 누락 차이(약, 개) | 오탐    | 오탐 차이 | 트립           | car-007 탐지 이벤트 (base → 이 실행) | car-007 정답 이벤트 |
| ---------------- | ---- | ----------- | ----------------- | ------- | --------- | -------------- | ------------------------------------ | ------------------- |
| partition (v3-A) | r1   | 1.0% → 1.7% | +4.2              | 41 → 41 | +0        | 87.0% → 86.0%  | 6 → 2                                | 6                   |
| partition (v3-A) | r2   | 1.0% → 1.7% | +4.2              | 41 → 41 | +0        | 87.0% → 86.0%  | 6 → 2                                | 6                   |
| partition (v3-A) | r3   | 1.0% → 1.7% | +4.2              | 41 → 41 | +0        | 87.0% → 86.0%  | 6 → 2                                | 6                   |
| watermark 20s    | r1   | 0.0% → 0.7% | +4.2              | 0 → 0   | +0        | 100.0% → 99.0% | 6 → 2                                | 6                   |
| watermark 20s    | r2   | 0.0% → 0.7% | +4.2              | 0 → 0   | +0        | 100.0% → 99.0% | 6 → 2                                | 6                   |
| watermark 20s    | r3   | 0.0% → 0.7% | +4.2              | 0 → 0   | +0        | 100.0% → 99.0% | 6 → 2                                | 6                   |
| hybrid 20s       | r1   | 0.0% → 0.7% | +4.2              | 0 → 0   | +0        | 100.0% → 99.0% | 6 → 2                                | 6                   |
| hybrid 20s       | r2   | 0.0% → 0.7% | +4.2              | 0 → 0   | +0        | 100.0% → 99.0% | 6 → 2                                | 6                   |
| hybrid 20s       | r3   | 0.0% → 0.7% | +4.2              | 0 → 0   | +0        | 100.0% → 99.0% | 6 → 2                                | 6                   |

## B. 인프라 장애 (hybrid 20s × 3회)

기준: A의 hybrid 20s base — 누락률 0.0% / 오탐 0 / 트립 100.0%, 최대 지연 2,018ms, chunk_log 3248

장애 구간 = 시작(pause·stop 명령 직전 시각) ~ 끝(B0·B1: unpause 명령이 끝난 시각, B2: docker start 뒤 pg_isready가 처음 성공한 시각).
재개 = 장애 끝 뒤 첫 processed_at − 장애 끝. 지연 분포는 최소 ~ 중앙 ~ p99 ~ 최대 (ms).

### B0. 조용한 구간 pause (시뮬레이터 시작 30초 뒤 docker pause 5초)

| 실행 | 장애 구간                   | 길이 s | 시작 시각 s (시뮬레이터 시작 / 첫 produced 기준) | [infra] 줄 | [infra] 예외별 | [dedup] 줄 | [conflict] 줄 | [retry] 줄 (예외; 묶음 최종 상태) | DLQ | vehicle_hold | chunk_log | 상태                           | 누락률 / 오탐 / 트립 | 이벤트: 기준과 | 커밋 LAG 합    |
| ---- | --------------------------- | ------ | ------------------------------------------------ | ---------- | -------------- | ---------- | ------------- | --------------------------------- | --- | ------------ | --------- | ------------------------------ | -------------------- | -------------- | -------------- |
| r1   | 00:19:05.864 ~ 00:19:10.990 | 5.13   | 29.4 / 29.0                                      | 0          | –              | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3247, 'LATE': 1} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r2   | 00:20:50.888 ~ 00:20:56.002 | 5.11   | 29.4 / 29.0                                      | 0          | –              | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3247, 'LATE': 1} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r3   | 00:22:35.845 ~ 00:22:40.966 | 5.12   | 29.4 / 28.9                                      | 0          | –              | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3247, 'LATE': 1} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |

| 실행 | 장애 중 produced 묶음 | 그 묶음 지연 ms               | 장애 중 processed_at 묶음 (시작 뒤 100ms 안 / 그 사이 / 끝 전 100ms 안) | 재개 ms | 장애 끝 뒤 1초 안 processed 묶음 | 최대 지연 ms (묶음) |
| ---- | --------------------- | ----------------------------- | ----------------------------------------------------------------------- | ------- | -------------------------------- | ------------------- |
| r1   | 1                     | 4,628 ~ 4,628 ~ 4,628 ~ 4,628 | 1 (0 / 0 / 1)                                                           | 8,038   | 0                                | 4,628 (car-076#24)  |
| r2   | 1                     | 4,639 ~ 4,639 ~ 4,639 ~ 4,639 | 1 (0 / 0 / 1)                                                           | 8,033   | 0                                | 4,639 (car-076#24)  |
| r3   | 1                     | 4,583 ~ 4,583 ~ 4,583 ~ 4,583 | 1 (0 / 0 / 1)                                                           | 8,076   | 0                                | 4,583 (car-076#24)  |

WARN·ERROR 줄: 세 실행 모두 0

- r1 첫 produced 기준 5초 구간별 produced 묶음 수: 0s 274, 5s 503, 10s 476, 15s 358, 20s 118, 25s 17, 30s 0, 35s 0, 40s 24, 45s 194, 50s 417, 55s 413, 60s 282, 65s 126, 70s 42, 75s 4

### B1. DB 응답 정지, 바쁜 구간 (시뮬레이터 시작 8초 뒤 docker pause 5초)

| 실행 | 장애 구간                   | 길이 s | 시작 시각 s (시뮬레이터 시작 / 첫 produced 기준) | [infra] 줄 | [infra] 예외별 | [dedup] 줄 | [conflict] 줄 | [retry] 줄 (예외; 묶음 최종 상태) | DLQ | vehicle_hold | chunk_log | 상태                           | 누락률 / 오탐 / 트립 | 이벤트: 기준과 | 커밋 LAG 합    |
| ---- | --------------------------- | ------ | ------------------------------------------------ | ---------- | -------------- | ---------- | ------------- | --------------------------------- | --- | ------------ | --------- | ------------------------------ | -------------------- | -------------- | -------------- |
| r1   | 00:31:55.231 ~ 00:32:00.350 | 5.12   | 7.4 / 6.8                                        | 0          | –              | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3240, 'LATE': 8} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r2   | 00:33:40.372 ~ 00:33:45.490 | 5.12   | 7.4 / 6.9                                        | 0          | –              | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r3   | 00:35:24.992 ~ 00:35:30.123 | 5.13   | 7.4 / 7.0                                        | 0          | –              | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |

| 실행 | 장애 중 produced 묶음 | 그 묶음 지연 ms             | 장애 중 processed_at 묶음 (시작 뒤 100ms 안 / 그 사이 / 끝 전 100ms 안) | 재개 ms | 장애 끝 뒤 1초 안 processed 묶음 | 최대 지연 ms (묶음) |
| ---- | --------------------- | --------------------------- | ----------------------------------------------------------------------- | ------- | -------------------------------- | ------------------- |
| r1   | 519                   | 157 ~ 2,737 ~ 5,047 ~ 5,142 | 23 (1 / 0 / 22)                                                         | 2       | 592                              | 6,798 (car-091#4)   |
| r2   | 518                   | 2 ~ 2,701 ~ 5,015 ~ 5,112   | 34 (7 / 0 / 27)                                                         | 1       | 589                              | 6,879 (car-091#4)   |
| r3   | 514                   | 194 ~ 2,807 ~ 5,063 ~ 5,180 | 24 (0 / 0 / 24)                                                         | 1       | 592                              | 6,915 (car-091#4)   |

WARN·ERROR 줄: 세 실행 모두 0

- r1 첫 produced 기준 5초 구간별 produced 묶음 수: 0s 275, 5s 509, 10s 473, 15s 355, 20s 117, 25s 17, 30s 0, 35s 0, 40s 25, 45s 200, 50s 414, 55s 413, 60s 279, 65s 126, 70s 41, 75s 4

### B2. DB 연결 끊김, 바쁜 구간, FailureClassifier 수정 전 (시뮬레이터 시작 8초 뒤 docker stop -t 2 → 5초 뒤 docker start)

| 실행 | 장애 구간                   | 길이 s | 시작 시각 s (시뮬레이터 시작 / 첫 produced 기준) | [infra] 줄 | [infra] 예외별 | [dedup] 줄 | [conflict] 줄 | [retry] 줄 (예외; 묶음 최종 상태)                                                        | DLQ | vehicle_hold | chunk_log | 상태                           | 누락률 / 오탐 / 트립 | 이벤트: 기준과 | 커밋 LAG 합    |
| ---- | --------------------------- | ------ | ------------------------------------------------ | ---------- | -------------- | ---------- | ------------- | ---------------------------------------------------------------------------------------- | --- | ------------ | --------- | ------------------------------ | -------------------- | -------------- | -------------- |
| r1   | 00:37:09.788 ~ 00:37:15.910 | 6.12   | 7.4 / 6.9                                        | 0          | –              | 0          | 0             | 3 (JpaSystemException ×3; car-040#5 PROCESSED, car-051#2 PROCESSED, car-091#3 PROCESSED) | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r2   | 00:39:30.817 ~ 00:39:36.845 | 6.03   | 7.4 / 6.9                                        | 0          | –              | 0          | 0             | 3 (JpaSystemException ×3; car-052#7 PROCESSED, car-069#6 PROCESSED, car-081#5 PROCESSED) | 0   | 0            | 3248      | {'PROCESSED': 3240, 'LATE': 8} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r3   | 00:41:15.439 ~ 00:41:21.500 | 6.06   | 7.4 / 6.9                                        | 0          | –              | 0          | 0             | 3 (JpaSystemException ×3; car-040#5 PROCESSED, car-091#3 PROCESSED, car-095#4 PROCESSED) | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |

| 실행 | 장애 중 produced 묶음 | 그 묶음 지연 ms             | 장애 중 processed_at 묶음 (시작 뒤 100ms 안 / 그 사이 / 끝 전 100ms 안) | 재개 ms | 장애 끝 뒤 1초 안 processed 묶음 | 최대 지연 ms (묶음) |
| ---- | --------------------- | --------------------------- | ----------------------------------------------------------------------- | ------- | -------------------------------- | ------------------- |
| r1   | 616                   | 154 ~ 3,088 ~ 5,859 ~ 5,958 | 298 (5 / 191 / 102)                                                     | 2       | 417                              | 7,634 (car-091#4)   |
| r2   | 602                   | 833 ~ 3,871 ~ 6,556 ~ 6,697 | 0 (0 / 0 / 0)                                                           | 378     | 667                              | 8,208 (car-091#4)   |
| r3   | 604                   | 182 ~ 3,098 ~ 5,796 ~ 5,944 | 267 (0 / 130 / 137)                                                     | 1       | 435                              | 7,636 (car-091#4)   |

| 실행 | stop 시각    | stopped (s, stop 기준) | start | started | ready (pg_isready) | healthy | start 뒤 첫 processed_at (s) | stop ~ start 사이 processed | start ~ ready 사이 processed |
| ---- | ------------ | ---------------------- | ----- | ------- | ------------------ | ------- | ---------------------------- | --------------------------- | ---------------------------- |
| r1   | 00:37:09.788 | 0.27                   | 5.32  | 5.47    | 6.12               | 10.93   | 0.47                         | 5                           | 293                          |
| r2   | 00:39:30.817 | 0.28                   | 5.33  | 5.47    | 6.03               | 10.83   | 1.08                         | 0                           | 0                            |
| r3   | 00:41:15.439 | 0.24                   | 5.28  | 5.44    | 6.06               | 10.87   | 0.51                         | 0                           | 267                          |

WARN·ERROR 종류별 (실행마다 줄 수, 숫자는 N으로 바꿈)

| 레벨  | 로거                   | 메시지 앞부분                                                                                                                                         | r1  | r2  | r3  |
| ----- | ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | --- | --- | --- |
| ERROR | SqlExceptionHelper     | An I/O error occurred while sending to the backend.                                                                                                   | 3   | 3   | 3   |
| ERROR | SqlExceptionHelper     | FATAL: terminating connection due to administrator command                                                                                            | 3   | 3   | 3   |
| ERROR | TransactionInterceptor | Application exception overridden by rollback exception                                                                                                | 3   | 3   | 3   |
| WARN  | ChunkHandler           | [retry] car-N#N attempt N/N JpaSystemException                                                                                                        | 3   | 3   | 3   |
| WARN  | PoolBase               | HikariPool-N - Failed to validate connection org.postgresql.jdbc.PgConnection@… (This connection has been closed.). Possibly consider using a shorter | 7   | 7   | 7   |
| WARN  | ProxyConnection        | HikariPool-N - Connection org.postgresql.jdbc.PgConnection@… marked as broken because of SQLSTATE(NPN), ErrorCode(N)                                  | 3   | 3   | 3   |
| WARN  | SqlExceptionHelper     | SQL Error: N, SQLState: N                                                                                                                             | 3   | 3   | 3   |
| WARN  | SqlExceptionHelper     | SQL Error: N, SQLState: NPN                                                                                                                           | 3   | 3   | 3   |

- r1 첫 produced 기준 5초 구간별 produced 묶음 수: 0s 275, 5s 509, 10s 473, 15s 355, 20s 117, 25s 17, 30s 0, 35s 0, 40s 24, 45s 201, 50s 413, 55s 414, 60s 279, 65s 126, 70s 41, 75s 4

### B2b. DB 연결 끊김, 바쁜 구간, FailureClassifier 수정 후 71ec27a (B2와 같은 조건)

| 실행 | 장애 구간                   | 길이 s | 시작 시각 s (시뮬레이터 시작 / 첫 produced 기준) | [infra] 줄 | [infra] 예외별 | [dedup] 줄 | [conflict] 줄 | [retry] 줄 (예외; 묶음 최종 상태)                                                        | DLQ | vehicle_hold | chunk_log | 상태                           | 누락률 / 오탐 / 트립 | 이벤트: 기준과 | 커밋 LAG 합    |
| ---- | --------------------------- | ------ | ------------------------------------------------ | ---------- | -------------- | ---------- | ------------- | ---------------------------------------------------------------------------------------- | --- | ------------ | --------- | ------------------------------ | -------------------- | -------------- | -------------- |
| r1   | 00:48:18.404 ~ 00:48:24.441 | 6.04   | 7.4 / 6.9                                        | 0          | –              | 0          | 0             | 3 (JpaSystemException ×3; car-040#5 PROCESSED, car-051#2 PROCESSED, car-091#3 PROCESSED) | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r2   | 00:50:03.032 ~ 00:50:09.080 | 6.05   | 7.4 / 6.9                                        | 0          | –              | 0          | 0             | 3 (JpaSystemException ×3; car-040#5 PROCESSED, car-091#3 PROCESSED, car-095#4 PROCESSED) | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r3   | 00:51:47.792 ~ 00:51:53.829 | 6.04   | 7.4 / 7.0                                        | 0          | –              | 0          | 0             | 3 (JpaSystemException ×3; car-040#5 PROCESSED, car-091#3 PROCESSED, car-095#4 PROCESSED) | 0   | 0            | 3248      | {'PROCESSED': 3241, 'LATE': 7} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |

| 실행 | 장애 중 produced 묶음 | 그 묶음 지연 ms             | 장애 중 processed_at 묶음 (시작 뒤 100ms 안 / 그 사이 / 끝 전 100ms 안) | 재개 ms | 장애 끝 뒤 1초 안 processed 묶음 | 최대 지연 ms (묶음) |
| ---- | --------------------- | --------------------------- | ----------------------------------------------------------------------- | ------- | -------------------------------- | ------------------- |
| r1   | 606                   | 2 ~ 7,714 ~ 10,519 ~ 10,627 | 5 (5 / 0 / 0)                                                           | 4,297   | 0                                | 12,179 (car-091#4)  |
| r2   | 604                   | 240 ~ 3,079 ~ 5,782 ~ 5,964 | 267 (0 / 133 / 134)                                                     | 1       | 435                              | 7,627 (car-091#4)   |
| r3   | 604                   | 660 ~ 3,753 ~ 6,478 ~ 6,635 | 0 (0 / 0 / 0)                                                           | 407     | 702                              | 8,314 (car-091#4)   |

| 실행 | stop 시각    | stopped (s, stop 기준) | start | started | ready (pg_isready) | healthy | start 뒤 첫 processed_at (s) | stop ~ start 사이 processed | start ~ ready 사이 processed |
| ---- | ------------ | ---------------------- | ----- | ------- | ------------------ | ------- | ---------------------------- | --------------------------- | ---------------------------- |
| r1   | 00:48:18.404 | 0.28                   | 5.33  | 5.48    | 6.04               | 10.92   | 5.01                         | 5                           | 0                            |
| r2   | 00:50:03.032 | 0.29                   | 5.32  | 5.43    | 6.05               | 10.88   | 0.45                         | 0                           | 267                          |
| r3   | 00:51:47.792 | 0.28                   | 5.33  | 5.48    | 6.04               | 10.85   | 1.12                         | 0                           | 0                            |

WARN·ERROR 종류별 (실행마다 줄 수, 숫자는 N으로 바꿈)

| 레벨  | 로거                   | 메시지 앞부분                                                                                                                                         | r1  | r2  | r3  |
| ----- | ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | --- | --- | --- |
| ERROR | SqlExceptionHelper     | An I/O error occurred while sending to the backend.                                                                                                   | 3   | 3   | 3   |
| ERROR | SqlExceptionHelper     | FATAL: terminating connection due to administrator command                                                                                            | 3   | 3   | 3   |
| ERROR | TransactionInterceptor | Application exception overridden by rollback exception                                                                                                | 3   | 3   | 3   |
| WARN  | ChunkHandler           | [retry] car-N#N attempt N/N JpaSystemException                                                                                                        | 3   | 3   | 3   |
| WARN  | PoolBase               | HikariPool-N - Failed to validate connection org.postgresql.jdbc.PgConnection@… (This connection has been closed.). Possibly consider using a shorter | 7   | 7   | 7   |
| WARN  | ProxyConnection        | HikariPool-N - Connection org.postgresql.jdbc.PgConnection@… marked as broken because of SQLSTATE(NPN), ErrorCode(N)                                  | 3   | 3   | 3   |
| WARN  | SqlExceptionHelper     | SQL Error: N, SQLState: N                                                                                                                             | 3   | 3   | 3   |
| WARN  | SqlExceptionHelper     | SQL Error: N, SQLState: NPN                                                                                                                           | 3   | 3   | 3   |

- r1 첫 produced 기준 5초 구간별 produced 묶음 수: 0s 274, 5s 503, 10s 476, 15s 358, 20s 118, 25s 17, 30s 0, 35s 0, 40s 24, 45s 194, 50s 417, 55s 413, 60s 282, 65s 126, 70s 42, 75s 4

### B2c. DB 연결 끊김, 바쁜 구간, 트랜잭션 예외 분류·로그 스택 60b34c4 (B2와 같은 조건)

| 실행 | 장애 구간                   | 길이 s | 시작 시각 s (시뮬레이터 시작 / 첫 produced 기준) | [infra] 줄 | [infra] 예외별        | [dedup] 줄 | [conflict] 줄 | [retry] 줄 (예외; 묶음 최종 상태) | DLQ | vehicle_hold | chunk_log | 상태                           | 누락률 / 오탐 / 트립 | 이벤트: 기준과 | 커밋 LAG 합    |
| ---- | --------------------------- | ------ | ------------------------------------------------ | ---------- | --------------------- | ---------- | ------------- | --------------------------------- | --- | ------------ | --------- | ------------------------------ | -------------------- | -------------- | -------------- |
| r1   | 08:22:04.551 ~ 08:22:10.647 | 6.10   | 7.2 / 6.6                                        | 3          | JpaSystemException ×3 | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3239, 'LATE': 9} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r2   | 08:24:18.352 ~ 08:24:24.454 | 6.10   | 7.4 / 6.8                                        | 3          | JpaSystemException ×3 | 1          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3240, 'LATE': 8} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |
| r3   | 08:26:03.218 ~ 08:26:09.354 | 6.14   | 7.3 / 6.9                                        | 3          | JpaSystemException ×3 | 0          | 0             | 0                                 | 0   | 0            | 3248      | {'PROCESSED': 3240, 'LATE': 8} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) |

| 실행 | 장애 중 produced 묶음 | 그 묶음 지연 ms             | 장애 중 processed_at 묶음 (시작 뒤 100ms 안 / 그 사이 / 끝 전 100ms 안) | 재개 ms | 장애 끝 뒤 1초 안 processed 묶음 | 최대 지연 ms (묶음) |
| ---- | --------------------- | --------------------------- | ----------------------------------------------------------------------- | ------- | -------------------------------- | ------------------- |
| r1   | 607                   | 3 ~ 3,949 ~ 6,464 ~ 6,522   | 5 (5 / 0 / 0)                                                           | 392     | 549                              | 8,025 (car-091#4)   |
| r2   | 616                   | 652 ~ 3,783 ~ 6,476 ~ 6,551 | 0 (0 / 0 / 0)                                                           | 339     | 716                              | 8,332 (car-091#4)   |
| r3   | 616                   | 657 ~ 3,775 ~ 6,491 ~ 6,566 | 0 (0 / 0 / 0)                                                           | 324     | 716                              | 8,254 (car-091#4)   |

| 실행 | stop 시각    | stopped (s, stop 기준) | start | started | ready (pg_isready) | healthy | start 뒤 첫 processed_at (s) | stop ~ start 사이 processed | start ~ ready 사이 processed |
| ---- | ------------ | ---------------------- | ----- | ------- | ------------------ | ------- | ---------------------------- | --------------------------- | ---------------------------- |
| r1   | 08:22:04.551 | 0.32                   | 5.36  | 5.52    | 6.10               | 10.88   | 1.12                         | 5                           | 0                            |
| r2   | 08:24:18.352 | 0.31                   | 5.36  | 5.52    | 6.10               | 10.95   | 1.08                         | 0                           | 0                            |
| r3   | 08:26:03.218 | 0.34                   | 5.39  | 5.55    | 6.14               | 10.96   | 1.07                         | 0                           | 0                            |

[infra] 줄의 스택: 원인 체인 (위 → 원인 순, 클래스 이름은 마지막 부분만)

| 실행 | 묶음      | 로그 시각 − stop (s) | 원인 체인 (클래스: 메시지)                                                                                                                                             | SQLState    | Suppressed | FailureClassifier 규칙과 이름이 같은 첫 클래스 | 묶음 최종 상태 | processed_at − stop (s) |
| ---- | --------- | -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | ---------- | ---------------------------------------------- | -------------- | ----------------------- |
| r1   | car-074#4 | +0.112               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.62                   |
| r1   | car-028#2 | +0.112               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.56                   |
| r1   | car-059#6 | +0.112               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.58                   |
| r2   | car-081#5 | +0.073               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.49                   |
| r2   | car-052#7 | +0.072               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.50                   |
| r2   | car-069#6 | +0.073               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.48                   |
| r3   | car-001#5 | +0.097               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.62                   |
| r3   | car-081#5 | +0.097               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.55                   |
| r3   | car-052#7 | +0.097               | JpaSystemException: Unable to rollback against JDBC Connection ← TransactionException: Unable to rollback against JDBC Connection ← SQLException: Connection is closed | 로그에 없음 | 0          | org.hibernate.TransactionException (깊이 1)    | PROCESSED      | +6.55                   |

WARN·ERROR 종류별 (실행마다 줄 수, 숫자는 N으로 바꿈)

| 레벨  | 로거                   | 메시지 앞부분                                                                                                                                         | r1  | r2  | r3  |
| ----- | ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | --- | --- | --- |
| ERROR | SqlExceptionHelper     | An I/O error occurred while sending to the backend.                                                                                                   | 3   | 3   | 3   |
| ERROR | SqlExceptionHelper     | FATAL: terminating connection due to administrator command                                                                                            | 3   | 3   | 3   |
| ERROR | TransactionInterceptor | Application exception overridden by rollback exception                                                                                                | 3   | 3   | 3   |
| WARN  | ChunkHandler           | [infra] car-N#N partition=N offset=N JpaSystemException → retry partition                                                                             | 3   | 3   | 3   |
| WARN  | PoolBase               | HikariPool-N - Failed to validate connection org.postgresql.jdbc.PgConnection@… (This connection has been closed.). Possibly consider using a shorter | 7   | 7   | 7   |
| WARN  | ProxyConnection        | HikariPool-N - Connection org.postgresql.jdbc.PgConnection@… marked as broken because of SQLSTATE(NPN), ErrorCode(N)                                  | 3   | 3   | 3   |
| WARN  | SqlExceptionHelper     | SQL Error: N, SQLState: N                                                                                                                             | 3   | 3   | 3   |
| WARN  | SqlExceptionHelper     | SQL Error: N, SQLState: NPN                                                                                                                           | 3   | 3   | 3   |

- r1 첫 produced 기준 5초 구간별 produced 묶음 수: 0s 280, 5s 506, 10s 474, 15s 355, 20s 114, 25s 17, 30s 0, 35s 0, 40s 25, 45s 202, 50s 414, 55s 413, 60s 278, 65s 125, 70s 41, 75s 4

### B2d. B2c와 같은 조건, expireGaps 맨 앞 pollReady 24c3e6e (1회)

| 실행 | [infra] 줄 | [retry] 줄 | [dedup] 줄 | `skip #a~#b` (a > b) 줄 | gap 포기 줄 (timeout / watermark) | DLQ | vehicle_hold | chunk_log | 상태                           | 누락률 / 오탐 / 트립 | 이벤트: 기준과 | 커밋 LAG 합    | start 뒤 첫 processed_at (s) | 최대 지연 ms (묶음) |
| ---- | ---------- | ---------- | ---------- | ----------------------- | --------------------------------- | --- | ------------ | --------- | ------------------------------ | -------------------- | -------------- | -------------- | ---------------------------- | ------------------- |
| r1   | 3          | 0          | 2          | 0                       | 7 / 1                             | 0   | 0            | 3248      | {'PROCESSED': 3240, 'LATE': 8} | 0.0% / 0 / 100.0%    | 같다           | 0 (파티션 6개) | 1.10                         | 8,260 (car-091#4)   |

## B. LATE 묶음과 빈 번호 포기

포기 = 앱 로그 `[reorder] gap {timeout|watermark}`. 시각 차이는 초. 장애 시작·끝은 B 표와 같다 (B2·B2b의 start = docker start 명령 직전). 재개 = 장애 시작 + 100ms 뒤 첫 processed_at.

| 실행   | LATE | 포기 (이유별 줄 수)    | 포기 번호 수 | LATE 묶음 = 포기 번호 | timeout 포기 | timeout 포기 시각 − 장애 끝 | − docker start  | − 재개          | timeout 포기 LATE 중 produced가 장애 구간 안 | 그 produced − 장애 끝 |
| ------ | ---- | ---------------------- | ------------ | --------------------- | ------------ | --------------------------- | --------------- | --------------- | -------------------------------------------- | --------------------- |
| A base | 1    | watermark 1            | 1            | 같다                  | –            | –                           | –               | –               | –                                            | –                     |
| B1 r1  | 8    | timeout 7, watermark 1 | 8            | 같다                  | 7            | -0.027 ~ -0.002             | –               | +0.010 ~ +0.035 | 7 / 7                                        | -4.933 ~ -3.680       |
| B1 r2  | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | -0.037 ~ -0.013             | –               | +0.005 ~ +0.029 | 6 / 6                                        | -4.914 ~ -3.771       |
| B1 r3  | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | -0.041 ~ -0.012             | –               | +0.009 ~ +0.038 | 6 / 6                                        | -4.954 ~ -3.810       |
| B2 r1  | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | -0.297 ~ -0.258             | +0.506 ~ +0.545 | +0.036 ~ +0.075 | 6 / 6                                        | -5.926 ~ -4.786       |
| B2 r2  | 8    | timeout 7, watermark 1 | 8            | 같다                  | 7            | +0.421 ~ +0.512             | +1.118 ~ +1.209 | +0.043 ~ +0.134 | 7 / 7                                        | -5.896 ~ -4.644       |
| B2 r3  | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | -0.232 ~ -0.180             | +0.548 ~ +0.600 | +0.036 ~ +0.088 | 6 / 6                                        | -5.868 ~ -4.726       |
| B2b r1 | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | +4.337 ~ +4.367             | +5.048 ~ +5.078 | +0.040 ~ +0.070 | 6 / 6                                        | -5.838 ~ -4.697       |
| B2b r2 | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | -0.247 ~ -0.223             | +0.479 ~ +0.503 | +0.031 ~ +0.055 | 6 / 6                                        | -5.863 ~ -4.722       |
| B2b r3 | 7    | timeout 6, watermark 1 | 7            | 같다                  | 6            | +0.451 ~ +0.483             | +1.159 ~ +1.191 | +0.044 ~ +0.076 | 6 / 6                                        | -5.863 ~ -4.722       |
| B2c r1 | 9    | timeout 8, watermark 1 | 9            | 같다                  | 8            | +0.435 ~ +0.520             | +1.168 ~ +1.253 | +0.043 ~ +0.128 | 8 / 8                                        | -5.799 ~ -4.446       |
| B2c r2 | 8    | timeout 7, watermark 2 | 8            | 같다                  | 7            | +0.378 ~ +0.476             | +1.117 ~ +1.215 | +0.039 ~ +0.137 | 7 / 7                                        | -5.970 ~ -4.714       |
| B2c r3 | 8    | timeout 7, watermark 1 | 8            | 같다                  | 7            | +0.367 ~ +0.417             | +1.115 ~ +1.165 | +0.043 ~ +0.093 | 7 / 7                                        | -5.985 ~ -4.730       |

포기한 번호별

| 실행   | 이유      | 번호       | chunk_log 상태 | 포기 시각 − 장애 끝 (s) | produced − 장애 끝 (s) |
| ------ | --------- | ---------- | -------------- | ----------------------- | ---------------------- |
| A base | watermark | car-067#13 | LATE           | –                       | –                      |
| B1 r1  | timeout   | car-080#2  | LATE           | -0.027                  | -3.680                 |
| B1 r1  | timeout   | car-091#3  | LATE           | -0.023                  | -4.933                 |
| B1 r1  | timeout   | car-000#2  | LATE           | -0.022                  | -4.434                 |
| B1 r1  | timeout   | car-082#1  | LATE           | -0.017                  | -4.276                 |
| B1 r1  | timeout   | car-009#3  | LATE           | -0.016                  | -4.143                 |
| B1 r1  | timeout   | car-027#3  | LATE           | -0.015                  | -4.759                 |
| B1 r1  | timeout   | car-097#1  | LATE           | -0.002                  | -4.821                 |
| B1 r1  | watermark | car-067#13 | LATE           | +7.676                  | +7.761                 |
| B1 r2  | timeout   | car-027#3  | LATE           | -0.037                  | -4.855                 |
| B1 r2  | timeout   | car-082#1  | LATE           | -0.030                  | -4.369                 |
| B1 r2  | timeout   | car-097#1  | LATE           | -0.024                  | -4.914                 |
| B1 r2  | timeout   | car-080#2  | LATE           | -0.018                  | -3.771                 |
| B1 r2  | timeout   | car-000#2  | LATE           | -0.014                  | -4.527                 |
| B1 r2  | timeout   | car-009#3  | LATE           | -0.013                  | -4.238                 |
| B1 r2  | watermark | car-067#13 | LATE           | +7.584                  | +7.667                 |
| B1 r3  | timeout   | car-027#3  | LATE           | -0.041                  | -4.892                 |
| B1 r3  | timeout   | car-080#2  | LATE           | -0.041                  | -3.810                 |
| B1 r3  | timeout   | car-000#2  | LATE           | -0.031                  | -4.567                 |
| B1 r3  | timeout   | car-097#1  | LATE           | -0.025                  | -4.954                 |
| B1 r3  | timeout   | car-082#1  | LATE           | -0.024                  | -4.413                 |
| B1 r3  | timeout   | car-009#3  | LATE           | -0.012                  | -4.273                 |
| B1 r3  | watermark | car-067#13 | LATE           | +7.546                  | +7.628                 |
| B2 r1  | timeout   | car-080#2  | LATE           | -0.297                  | -4.786                 |
| B2 r1  | timeout   | car-000#2  | LATE           | -0.292                  | -5.538                 |
| B2 r1  | timeout   | car-082#1  | LATE           | -0.288                  | -5.380                 |
| B2 r1  | timeout   | car-097#1  | LATE           | -0.286                  | -5.926                 |
| B2 r1  | timeout   | car-009#3  | LATE           | -0.278                  | -5.245                 |
| B2 r1  | timeout   | car-027#3  | LATE           | -0.258                  | -5.868                 |
| B2 r1  | watermark | car-067#13 | LATE           | +6.574                  | +6.656                 |
| B2 r2  | timeout   | car-091#3  | LATE           | +0.421                  | -5.896                 |
| B2 r2  | timeout   | car-027#3  | LATE           | +0.425                  | -5.721                 |
| B2 r2  | timeout   | car-009#3  | LATE           | +0.433                  | -5.103                 |
| B2 r2  | timeout   | car-097#1  | LATE           | +0.456                  | -5.784                 |
| B2 r2  | timeout   | car-080#2  | LATE           | +0.458                  | -4.644                 |
| B2 r2  | timeout   | car-000#2  | LATE           | +0.461                  | -5.397                 |
| B2 r2  | timeout   | car-082#1  | LATE           | +0.512                  | -5.238                 |
| B2 r2  | watermark | car-067#13 | LATE           | +6.713                  | +6.798                 |
| B2 r3  | timeout   | car-027#3  | LATE           | -0.232                  | -5.810                 |
| B2 r3  | timeout   | car-009#3  | LATE           | -0.226                  | -5.188                 |
| B2 r3  | timeout   | car-097#1  | LATE           | -0.216                  | -5.868                 |
| B2 r3  | timeout   | car-082#1  | LATE           | -0.190                  | -5.323                 |
| B2 r3  | timeout   | car-080#2  | LATE           | -0.182                  | -4.726                 |
| B2 r3  | timeout   | car-000#2  | LATE           | -0.180                  | -5.481                 |
| B2 r3  | watermark | car-067#13 | LATE           | +6.630                  | +6.714                 |
| B2b r1 | timeout   | car-080#2  | LATE           | +4.337                  | -4.697                 |
| B2b r1 | timeout   | car-000#2  | LATE           | +4.342                  | -5.449                 |
| B2b r1 | timeout   | car-082#1  | LATE           | +4.348                  | -5.291                 |
| B2b r1 | timeout   | car-097#1  | LATE           | +4.350                  | -5.838                 |
| B2b r1 | timeout   | car-009#3  | LATE           | +4.361                  | -5.160                 |
| B2b r1 | timeout   | car-027#3  | LATE           | +4.367                  | -5.774                 |
| B2b r1 | watermark | car-067#13 | LATE           | +6.653                  | +6.745                 |
| B2b r2 | timeout   | car-027#3  | LATE           | -0.247                  | -5.803                 |
| B2b r2 | timeout   | car-082#1  | LATE           | -0.237                  | -5.319                 |
| B2b r2 | timeout   | car-097#1  | LATE           | -0.230                  | -5.863                 |
| B2b r2 | timeout   | car-080#2  | LATE           | -0.229                  | -4.722                 |
| B2b r2 | timeout   | car-000#2  | LATE           | -0.225                  | -5.476                 |
| B2b r2 | timeout   | car-009#3  | LATE           | -0.223                  | -5.183                 |
| B2b r2 | watermark | car-067#13 | LATE           | +6.637                  | +6.715                 |
| B2b r3 | timeout   | car-082#1  | LATE           | +0.451                  | -5.318                 |
| B2b r3 | timeout   | car-097#1  | LATE           | +0.459                  | -5.863                 |
| B2b r3 | timeout   | car-080#2  | LATE           | +0.460                  | -4.722                 |
| B2b r3 | timeout   | car-000#2  | LATE           | +0.463                  | -5.476                 |
| B2b r3 | timeout   | car-009#3  | LATE           | +0.468                  | -5.184                 |
| B2b r3 | timeout   | car-027#3  | LATE           | +0.483                  | -5.804                 |
| B2b r3 | watermark | car-067#13 | LATE           | +6.629                  | +6.715                 |
| B2c r1 | timeout   | car-091#3  | LATE           | +0.435                  | -5.699                 |
| B2c r1 | timeout   | car-080#2  | LATE           | +0.438                  | -4.446                 |
| B2c r1 | timeout   | car-000#2  | LATE           | +0.442                  | -5.199                 |
| B2c r1 | timeout   | car-009#3  | LATE           | +0.444                  | -4.906                 |
| B2c r1 | timeout   | car-097#1  | LATE           | +0.450                  | -5.586                 |
| B2c r1 | timeout   | car-082#1  | LATE           | +0.486                  | -5.045                 |
| B2c r1 | timeout   | car-027#3  | LATE           | +0.516                  | -5.524                 |
| B2c r1 | timeout   | car-081#5  | LATE           | +0.520                  | -5.799                 |
| B2c r1 | watermark | car-067#13 | LATE           | +6.906                  | +6.994                 |
| B2c r2 | timeout   | car-080#2  | LATE           | +0.378                  | -4.714                 |
| B2c r2 | timeout   | car-000#2  | LATE           | +0.382                  | -5.471                 |
| B2c r2 | timeout   | car-027#3  | LATE           | +0.385                  | -5.796                 |
| B2c r2 | timeout   | car-082#1  | LATE           | +0.387                  | -5.313                 |
| B2c r2 | timeout   | car-097#1  | LATE           | +0.412                  | -5.859                 |
| B2c r2 | timeout   | car-091#3  | LATE           | +0.472                  | -5.970                 |
| B2c r2 | timeout   | car-009#3  | LATE           | +0.476                  | -5.177                 |
| B2c r2 | watermark | car-067#13 | LATE           | +6.643                  | +6.722                 |
| B2c r3 | timeout   | car-097#1  | LATE           | +0.367                  | -5.873                 |
| B2c r3 | timeout   | car-091#3  | LATE           | +0.380                  | -5.985                 |
| B2c r3 | timeout   | car-009#3  | LATE           | +0.385                  | -5.195                 |
| B2c r3 | timeout   | car-080#2  | LATE           | +0.400                  | -4.730                 |
| B2c r3 | timeout   | car-000#2  | LATE           | +0.404                  | -5.485                 |
| B2c r3 | timeout   | car-082#1  | LATE           | +0.407                  | -5.333                 |
| B2c r3 | timeout   | car-027#3  | LATE           | +0.417                  | -5.813                 |
| B2c r3 | watermark | car-067#13 | LATE           | +6.629                  | +6.705                 |

## C. 역직렬화 실패 (hybrid 20s, key=car-050 value=not-json 1건)

| 항목                                                              | 값                                                                                                    |
| ----------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| 주입 시각 (시뮬레이터 시작 기준 / 첫 produced 기준)               | 00:24:20.959 (29.3s / 28.8s)                                                                          |
| vehicle_hold                                                      | car-050 chunk_seq=NULL reason=unreadable: DomainException: Json 데이터 처리 중 에러가 발생하였습니다. |
| DLQ 메시지 (key, 이유)                                            | car-050 HELD ×16, car-050 UNREADABLE ×1                                                               |
| UNREADABLE 원래 위치 (partition@offset)                           | 5@86362                                                                                               |
| car-050 묶음 파티션                                               | 5                                                                                                     |
| car-050 chunk_log 상태                                            | {'PROCESSED': 15, 'HELD': 16}                                                                         |
| car-050 HELD 번호                                                 | #15~#30                                                                                               |
| car-050 HELD 아닌 번호                                            | #0~#14                                                                                                |
| car-050 HELD 아닌 마지막 묶음 (번호, 오프셋, produced, processed) | #14, 86312, 00:24:09.928 (17.8s), 00:24:09.933 (17.8s)                                                |
| car-050 첫 HELD 묶음 (번호, 오프셋, produced, processed)          | #15, 86379, 00:24:39.928 (47.8s), 00:24:39.935 (47.8s)                                                |
| car-050 오프셋 < UNREADABLE 오프셋인 묶음 중 HELD                 | 0                                                                                                     |
| car-050 오프셋 > UNREADABLE 오프셋인 묶음 중 HELD 아님            | 0                                                                                                     |
| chunk_log / 상태                                                  | 3248 / {'PROCESSED': 3231, 'LATE': 1, 'HELD': 16}                                                     |
| 누락률 / 오탐 / 트립                                              | 0.5% / 0 / 99.5% (기준 0.0% / 0 / 100.0%)                                                             |
| car-050을 뺀 99대 이벤트: 기준과                                  | 같다                                                                                                  |
| car-050 탐지 이벤트 (기준 → 이 실행)                              | 6 → 3                                                                                                 |
| 커밋 LAG 합                                                       | 0 (파티션 6개)                                                                                        |
| [infra] / [retry] / [conflict] 줄                                 | 0 / 0 / 0                                                                                             |

## 관찰

1. **car-007 (A, 9실행 모두 같음)**: #20이 FAILED, #21~#38(18개)이 HELD이고, #20보다 작은 번호 중 HELD는 없다. vehicle_hold는 car-007 1행(chunk_seq 20).
   DLQ 메시지는 19개(FAILED 1 + HELD 18)로 chunk_log의 FAILED·HELD 수와 같다. car-007#20의 `[retry]` 줄은 attempt 1/3, 2/3 두 줄이다.
2. **car-023#10 (A, 9실행)**: `[retry]` attempt 1/3, 2/3 두 줄 뒤 PROCESSED. car-023의 DLQ 메시지·vehicle_hold는 0. 이 묶음 지연은 partition 7~23ms, watermark 2,010~2,017ms, hybrid 10~37ms.
3. **car-007을 뺀 99대 이벤트**: 9실행 모두 같은 구성 base와 정확히 같다 (partition 629개, watermark·hybrid 594개).
4. **정확도 차이**: 세 구성 모두 base 대비 누락 +4.2개(약), 오탐 차이 0, 트립 −1.0%p (partition 87.0 → 86.0%, watermark·hybrid 100.0 → 99.0%).
   car-007의 탐지 이벤트는 base 6개(정답 6개) → fault 2개다.
5. **car-007과 같은 파티션(0번, 다른 차량 18대, 579묶음)의 지연**: partition base p50 4.9ms·p99 24ms → fault 5.0~5.3ms·23~27ms, watermark 2,004.8·2,502 → 2,006.0~2,006.8·2,496~2,505ms,
   hybrid 5.2·1,640 → 5.2~6.1·1,633~1,638ms. 최대는 partition 345 → 292~329ms, watermark 3,308 → 3,307~3,325ms, hybrid 1,951 → 1,955~1,963ms.
6. **커밋 위치**: A 12·B0 3·B1 3·B2 3·B2b 3·B2c 3·C 1, 28실행 모두 앱을 끄기 전 telemetry 6개 파티션의 LAG가 0이다.
7. **완료 대기**: partition base 78ms → fault 70~78ms, watermark 1,520 → 1,661~1,729ms, hybrid 52 → 75~85ms.
8. **B0 pause 시점**: pause는 시뮬레이터 시작 뒤 29.4s(첫 produced 기준 28.9~29.0s)에 시작해 5.11~5.13s 이어졌다. 그동안 produced 된 묶음은 1개(car-076#24)다.
   첫 produced 기준 5초 구간별 produced 묶음 수는 25s 17, 30s 0, 35s 0, 40s 24다 (5s 503, 50s 417이 가장 많은 구간).
9. **B0 결과 (3실행 같음)**: `[infra]`·`[retry]`·`[conflict]`·`[dedup]` 줄 0, 앱 로그 WARN·ERROR 0, DLQ 0, vehicle_hold 0, chunk_log 3,248(PROCESSED 3,247, LATE 1).
   누락률 0.0%·오탐 0·트립 100.0%이고 이벤트가 기준과 같다.
10. **B0 최대 지연**: 3실행 모두 car-076#24로 4,583~4,639ms (기준 최대 2,018ms). 이 묶음은 pause 중에 produced 됐고, processed_at은 unpause 로그 시각보다 34~35ms 이르다.
11. **B1 pause 시점**: 시뮬레이터 시작 뒤 7.4s(첫 produced 기준 6.8~7.0s)에 시작해 5.12~5.13s. 그동안 produced 된 묶음은 514~519개다.
12. **B1 결과 (3실행)**: `[infra]`·`[retry]`·`[conflict]`·`[dedup]` 줄 0, 앱 로그 WARN·ERROR 0, DLQ 0, vehicle_hold 0, chunk_log 3,248, 커밋 LAG 0.
    누락률 0.0%·오탐 0·트립 100.0%이고 이벤트가 기준과 같다. LATE는 8 / 7 / 7 (기준 1).
13. **B1 장애 구간의 processed_at**: 23 / 34 / 24개이고, 모두 pause 시작 뒤 100ms 안(1 / 7 / 0개) 또는 끝 전 100ms 안(22 / 27 / 24개)이다. 그 사이는 3실행 모두 0개다.
    장애 끝 뒤 첫 processed_at까지 2 / 1 / 1ms, 장애 끝 뒤 1초 안에 processed 된 묶음은 592 / 589 / 592개다.
    장애 중 produced 된 묶음의 지연 중앙값 2,701~2,807ms, 최대 5,112~5,180ms. 전체 최대 지연은 6,798~6,915ms(3실행 모두 car-091#4).
14. **B2(수정 전) 시점 (stop 기준)**: stopped 0.24~0.28s, start 5.28~5.33s, started 5.44~5.47s, ready 6.03~6.12s, healthy 10.83~10.93s. 장애 구간(stop ~ ready)에 produced 된 묶음은 602~616개다.
15. **B2(수정 전) 예외 (3실행 같은 수)**: `[infra]` 줄 0. `[retry]` 3줄, 모두 `attempt 1/3 JpaSystemException`이고 stop 뒤 0.055~0.097s에 찍혔다.
    `[retry]`된 묶음 9개(실행마다 3개)는 모두 최종 PROCESSED이고, processed_at은 stop 뒤 5.79~6.46s(start 뒤)다.
    WARN·ERROR: ERROR SqlExceptionHelper `FATAL: terminating connection due to administrator command` 3, `An I/O error occurred while sending to the backend.` 3,
    ERROR TransactionInterceptor `Application exception overridden by rollback exception` 3, WARN SqlExceptionHelper `SQL Error` 3 + 3,
    WARN Hikari PoolBase `Failed to validate connection … (This connection has been closed.)` 7, WARN Hikari ProxyConnection `… marked as broken because of SQLSTATE(…)` 3, WARN ChunkHandler `[retry]` 3.
16. **B2(수정 전) 처리 재개**: stop ~ start 사이 processed 5 / 0 / 0개(r1의 5개는 stop 뒤 4ms 안), start 뒤 첫 processed_at 0.47 / 1.08 / 0.51s, start ~ ready 사이 processed 293 / 0 / 267개.
    ready 뒤 첫 processed_at까지 2 / 378 / 1ms. 장애 중 produced 된 묶음의 지연 중앙값 3,088~3,871ms, 최대 5,944~6,697ms. 전체 최대 지연은 7,634~8,208ms(3실행 모두 car-091#4).
17. **B2(수정 전) 결과 (3실행)**: 결과 행이 나왔고(앱 유지), DLQ 0, vehicle_hold 0, chunk_log 3,248, `[dedup]`·`[conflict]` 0, 커밋 LAG 0.
    누락률 0.0%·오탐 0·트립 100.0%이고 이벤트가 기준과 같다. LATE는 7 / 8 / 7 (기준 1).
18. **C**: UNREADABLE 1건의 원래 위치는 5@86362이고, car-050 묶음도 모두 파티션 5에 있다. vehicle_hold는 car-050 1행(chunk_seq NULL, `unreadable: DomainException…`).
    DLQ 메시지는 car-050 UNREADABLE 1 + HELD 16. car-050 #0~#14(오프셋 < 86362)는 PROCESSED, #15~#30(오프셋 > 86362)은 HELD다.
    car-050 #14는 첫 produced 기준 17.8s, #15는 47.8s에 produced 됐다 (주입은 28.8s).
19. **C 정확도**: car-050을 뺀 99대 이벤트는 기준과 같다. car-050 탐지 이벤트는 6 → 3, 누락률 0.0 → 0.5%, 오탐 0, 트립 99.5%. `[infra]`·`[retry]`·`[conflict]` 줄 0.
20. **B2b(수정 후) 예외 (3실행 같은 수)**: `[infra]` 줄 0. `[retry]` 3줄, 모두 `attempt 1/3 JpaSystemException`이고 stop 뒤 0.077~0.098s에 찍혔다. `[retry]`된 묶음 9개는 모두 최종 PROCESSED.
    WARN·ERROR 8종류와 줄 수는 B2(수정 전)와 같다. B2·B2b 6실행 모두 `TransactionInterceptor`의 `Application exception overridden by rollback exception` ERROR가 3줄이고 `[retry]` 줄 수와 같다.
    그 ERROR 줄에 찍힌 예외는 `JpaSystemException` ← `GenericJDBCException` ← `PSQLException: FATAL: terminating connection due to administrator command`이다.
    `[retry]` 줄에 찍힌 예외(ChunkHandler가 받은 예외)는 클래스 이름만 남아 원인 체인은 로그에 없다.
21. **B2b(수정 후) 처리 재개**: start 뒤 첫 processed_at 5.01 / 0.45 / 1.12s, ready 뒤 첫 processed_at까지 4,297 / 1 / 407ms. `[retry]`된 묶음의 processed_at은 stop 뒤 10.33~10.38 / 5.77~5.80 / 6.44~6.49s.
    장애 중 produced 된 묶음 604~606개, 지연 중앙값 7,714 / 3,079 / 3,753ms. 전체 최대 지연 12,179 / 7,627 / 8,314ms(3실행 모두 car-091#4).
22. **B2b(수정 후) 결과**: DLQ 0, vehicle_hold 0, chunk_log 3,248, `[dedup]`·`[conflict]` 0, 커밋 LAG 0. 누락률 0.0%·오탐 0·트립 100.0%이고 이벤트가 기준과 같다. LATE 7 / 7 / 7.
23. **LATE와 빈 번호 포기 (B1·B2·B2b 9실행)**: 실행마다 LATE 묶음 집합이 gap timeout·gap watermark가 포기한 번호 집합과 같다.
    watermark 포기는 실행마다 1개(car-067#13)이고 A의 hybrid base에서도 같은 번호가 watermark로 포기돼 LATE였다. timeout 포기는 6~7개(car-000#2, car-009#3, car-027#3, car-080#2, car-082#1, car-097#1, 일부 실행에서 car-091#3).
24. **timeout 포기된 LATE 묶음의 produced_at**: 9실행 모두 장애 구간 안이다 (장애 끝 기준 B1 −4.954~−3.680s, B2 −5.926~−4.644s, B2b −5.863~−4.697s).
25. **timeout 포기 시각**: 장애 시작 + 100ms 뒤 첫 processed_at(재개) 기준 +0.005~+0.134s다. 장애 끝 기준으로는 B1 −0.041~−0.002s(unpause 명령이 끝나기 전),
    B2 −0.297~+0.512s, B2b −0.247~+4.367s이고, docker start 기준 B2 +0.506~+1.209s, B2b +0.479~+5.078s다.

26. **B2c 예외 (3실행)**: `[infra]` 3 / 3 / 3줄, `[retry]` 0, `[conflict]` 0, DLQ 0, vehicle_hold 0. `[infra]` 줄은 stop 뒤 0.112 / 0.072~0.073 / 0.097s에 찍혔고 9줄 모두 원인 체인이 같다:
    `org.springframework.orm.jpa.JpaSystemException: Unable to rollback against JDBC Connection` ← `org.hibernate.TransactionException: Unable to rollback against JDBC Connection` ← `java.sql.SQLException: Connection is closed`. Suppressed 0.
    FailureClassifier 규칙과 클래스 이름이 같은 첫 원인은 깊이 1의 `org.hibernate.TransactionException`이다. 체인 안 `SQLException`의 SQLState는 로그에 없다.
    그 `SQLException`은 `com.zaxxer.hikari.pool.ProxyConnection$ClosedConnection.lambda$getClosedConnection$0`(HikariCP 6.3.3)에서 던져졌고, jar 안 HikariCP 6.3.3의 이 람다 바이트코드는 `new SQLException("Connection is closed")`(인자 1개 생성자)다.
27. **B2c 롤백 ERROR**: `TransactionInterceptor` `Application exception overridden by rollback exception` ERROR는 실행마다 3줄로 `[infra]` 줄 수와 같다. 이 ERROR 줄의 예외는 9줄 모두
    `JpaSystemException: JDBC exception executing SQL [select clr1_0.id from v3.chunk_log … where clr1_0.vehicle_id=? and clr1_0.chunk_seq=? …] [FATAL: terminating connection due to administrator command]`이다.
    WARN·ERROR 종류와 줄 수는 `[retry]` 3줄이 `[infra]` 3줄로 바뀐 것 말고는 B2·B2b와 같다.
28. **B2c 컨테이너 재시도**: `Seeking to offset` 줄은 3 / 4 / 3개, `Record in retry and not yet recovered` 줄은 3 / 3 / 3개이고 stop 뒤 1.10~1.15s에 찍혔다. seek 오프셋에는 `[infra]` 묶음의 (파티션, 오프셋)이 모두 들어 있다.
    r2에는 `[infra]` 묶음이 없는 파티션 1의 seek(offset 86131)가 하나 더 있다. `[infra]` 묶음 9개는 모두 최종 PROCESSED이고 processed_at은 stop 뒤 6.48~6.62s(ready 뒤)다.
29. **B2c 처리 재개·지연**: start 뒤 첫 processed_at 1.12 / 1.08 / 1.07s, ready 뒤 첫 processed_at까지 392 / 339 / 324ms. stop ~ start 사이 processed 5 / 0 / 0개, start ~ ready 사이 processed 0 / 0 / 0개.
    장애 중 produced 된 묶음 607 / 616 / 616개, 그 지연 중앙값 3,949 / 3,783 / 3,775ms. 전체 최대 지연 8,025 / 8,332 / 8,254ms(3실행 모두 car-091#4). B2는 7,634~8,208ms, B2b는 7,627~12,179ms였다.
30. **B2c 결과**: chunk_log 3,248, 커밋 LAG 0, 누락률 0.0%·오탐 0·트립 100.0%, 이벤트가 기준과 같다. LATE 9 / 8 / 8. 실행마다 LATE 묶음은 포기 번호와 같다(timeout 8 / 7 / 7 + watermark car-067#13).
    timeout으로 포기된 LATE는 모두 장애 중 produced 됐다(장애 끝 기준 −5.985~−4.446s). timeout 포기 시각은 재개 기준 +0.039~+0.137s, docker start 기준 +1.115~+1.253s다.
    timeout 포기 번호는 관찰 23의 6개에 car-091#3(3실행 모두)과 car-081#5(r1)가 더해진 것이다.
31. **B2c r2의 `[dedup]` 1줄**: `[infra]` 묶음 car-081#5(partition 2, offset 84147)가 08:24:24.844(stop +6.49s)에 PROCESSED로 기록됐고, 08:24:24.937에 같은 오프셋으로 `[dedup] skip car-081#5`가 찍혔다.
    그 직전 08:24:24.842에 `[reorder] gap watermark car-081 skip #5~#4`(시작 번호 > 끝 번호) 줄이 있다. r2의 gap watermark 줄은 2개(car-081 #5~#4, car-067 #13~#13)이고 포기 번호는 8개다.

32. **B2d (1회)**: `[infra]` 3줄(car-001#5 p1@87273, car-081#5 p2@85269, car-052#7 p4@76207, stop +0.089s), `[retry]` 0, `skip #a~#b`(a > b) 줄 0, DLQ 0, vehicle_hold 0. 누락률 0.0%·오탐 0·트립 100.0%이고 이벤트가 기준과 같다. LATE 8.
    `[dedup]`은 2줄이다: car-052#7(p4@76207)은 08:35:25.308에 PROCESSED로 기록된 뒤 25.317에, car-001#5(p1@87273)는 25.296에 PROCESSED로 기록된 뒤 25.358에 같은 오프셋으로 `[dedup] skip`이 찍혔다.
    car-081#5는 25.366에 PROCESSED이고 `[dedup]` 줄이 없다. 세 오프셋의 `Seeking to offset` 줄은 stop 뒤 1.13s(08:35:19.892~19.899)에 있다.

## 해석

### 1. 묶음 탓 실패는 차량 하나로 격리된다

car-007#20을 매번 실패하게 해도 다른 99대의 탐지 이벤트는 세 구성 9회 모두 기준과 정확히 같다(관찰 3).
같은 파티션의 다른 18대도 지연에 차이가 없고(관찰 5), 커밋 위치는 끝까지 전진했다(관찰 6).
기본 에러 핸들러는 10번 재시도한 뒤 레코드를 건너뛴다. 그러면 그 차량은 깨진 상태로 다음 묶음을 탐지하고, OffsetTracker에서 미완료로 남은 레코드 때문에 커밋도 멈춘다. 이번 구조는 두 문제를 모두 없앤다.

### 2. 보류는 "놓치더라도 틀리지 않는" 쪽을 고른다

car-007은 정답 이벤트 6개 중 4개를 잃었지만 오탐은 0이다(관찰 4). 실패한 묶음 뒤를 탐지하지 않으므로 유령 이벤트가 생기지 않는다.
대가는 보수성이다. C에서 car-050과 아무 관계없는 쓰레기 레코드 1건 때문에 car-050이 보류됐고, 탐지 이벤트가 6개에서 3개로 줄었다(관찰 18·19).
번호를 알 수 없는 레코드로는 상태가 깨졌는지 판단할 수 없어서 안전한 쪽을 택한 것이다. 보류를 풀고 DLQ를 다시 처리하는 기능은 아직 없다.

### 3. 인프라 장애 분류는 실제 예외를 보고 나서야 맞았다

|     | 분류기                         | 실제로 받은 예외             | 결과                                                     |
| --- | ------------------------------ | ---------------------------- | -------------------------------------------------------- |
| B2  | 최상위 타입만                  | 롤백 실패 JpaSystemException | 묶음 탓 [retry] (DLQ 0은 2번째 시도 중 DB가 복구된 덕분) |
| B2b | + 원인 체인의 SQLState(08·57P) | 같음                         | 여전히 [retry]                                           |
| B2c | + 트랜잭션 예외                | 같음                         | [infra], 깊이 1의 org.hibernate.TransactionException     |

연결이 끊기면 쿼리 예외(57P01) 다음에 롤백도 실패한다. Spring은 이때 원래 예외 대신 롤백 예외를 던진다(TransactionInterceptor "overridden by rollback exception").
롤백 예외 체인 끝의 SQLException은 HikariCP가 닫힌 연결에서 SQLState 없이 만든 것이라, SQLState 규칙으로는 잡을 수 없다(관찰 26).
B2b의 단위 테스트는 쿼리 예외를 가정했기 때문에 통과했지만, 실제 상황은 잡지 못했다. 예외 분류는 측정으로 실제 예외를 확인한 다음에 테스트로 고정해야 한다.
트랜잭션 예외를 인프라로 보면 트랜잭션 설정 오류(IllegalTransactionStateException 등)도 파티션째 무한 재시도가 된다. 다만 그런 오류는 모든 묶음에서 나므로, 차량을 하나씩 보류하는 것보다 바로 드러나는 편이 낫다.

### 4. DB가 멈추는 것과 끊기는 것은 다르게 보인다

pause(B1)에서는 예외가 하나도 없었다. 쿼리가 응답을 기다리며 멈춰 있다가 unpause 1~2ms 뒤 이어서 처리됐다(관찰 13). 예외가 없으니 분류기까지 오지도 않는다.
이 상태가 길어지면 로그도 없이 파티션이 멈춘다. 이를 감지하려면 JDBC 소켓 타임아웃이나 쿼리 타임아웃으로 "멈춤"을 "예외"로 바꿔야 한다(이번 범위 밖).
stop(B2c)에서는 실행 중이던 쿼리 3개만 예외가 났다. 나머지는 Hikari가 새 연결을 기다리며 멈췄다가 ready 0.3~0.4초 뒤 재개했다(관찰 29). 두 경우 모두 DLQ 0, 정확도는 기준과 같다.

### 5. 컨슈머가 멈추면 벽시계 gap-timeout이 오발동한다

DB 장애 동안 LATE가 1개에서 7~9개로 늘었다. 늘어난 LATE는 모두 gap timeout이 포기한 번호이고, 장애 중에 이미 produced 돼 Kafka에 도착해 있던 묶음이며, 포기 시각은 처리 재개 직후다(관찰 23~25·30).
컨슈머 자신이 멈춘 시간을 데이터가 늦게 온 것으로 잘못 센 것이다. 이번 데이터에서는 탐지 이벤트에 영향이 없었지만, 정지가 gap-timeout(3s)보다 길면 반드시 생긴다.
[infra] 경로는 에러 핸들러의 1초 백오프와 위치 되돌림이 더해져 재개가 늦으므로 LATE가 조금 더 많다(B2c 8~9개).

### 6. 처리 실패로 되돌린 묶음 (B2c r2, 수정함)

release가 실패한 묶음을 대기열로 되돌리면, 빈 번호가 없는데도 꺼내지 않은 상태가 된다. 컨테이너는 예외를 일으킨 레코드 위치로 되돌리므로, 되돌린 묶음이 다시 온다는 보장도 없다.
r2에서는 워터마크 조건이 빈 범위(#5~#4)를 포기하는 경로로 우연히 꺼냈다(관찰 31). 워터마크가 없는 sequence 모드라면 커밋이 멈출 수 있는 구조라, expireGaps가 먼저 대기열을 비우도록 고쳤다.
B2d에서는 빈 범위 포기가 0이 됐다. 대신 되돌린 묶음이 재전달보다 먼저 처리되면, 재전달된 레코드가 DUPLICATE로 걸러져 [dedup]이 생긴다(관찰 32, 3개 중 2개). 어느 쪽이 먼저든 결과는 같고, 이중 처리는 멱등 처리가 막는다.

### 남은 과제

- 컨슈머 정지 시간을 gap-timeout에서 빼기 (5)
- JDBC 소켓·쿼리 타임아웃으로 DB 무응답 감지 (4)
- 보류 해제와 DLQ 재처리 (2)
