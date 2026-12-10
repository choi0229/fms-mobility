# hybrid gap-timeout을 워터마크 마지막 전진 뒤부터 세기: 단위 테스트와 회귀

hybrid에서 gap-timeout을 "빈 번호를 기다리기 시작한 때"와 "그 파티션 워터마크가 마지막으로 전진한 때" 중 늦은 쪽부터 세도록 바꾼 뒤(`c5df012`), 기존 조건의 결과가 그대로인지 본다. 관찰만 적는다.

## 조건

- 코드: HEAD `29a06df` (`c5df012` 차량 맵 ConcurrentHashMap + `VehicleQueue.gapExpired(now, timeout, notBefore)`·`SequenceReorderBuffer.timeoutNotBefore`, `29a06df` 시뮬레이터 `--await-poll`).
  v3-event bootJar(11:42)에 `advanceWatermark`·`timeoutNotBefore`·`lastAdvanceMsByPartition`이 있는 것을 확인했다
- `bench/hybrid-backlog/run.sh` (11:42~11:49): `bench/stall/sweep.sh`와 같은 실행 방식(`bench/lateness/run.sh v3h 20s 1`, `POST_SIM_CMD=bench/dlq/post.sh`, `bench/dlq/dump.sh`)
  - reg-hyb: hybrid 20s, 장애 없음, `--drop-ratio=0.03` × 3 → hybrid.md(`bench/hybrid/raw/0.03/v3h-20s`)와 같은 회차끼리 비교
  - B2-hyb: hybrid 20s, 시뮬레이터 시작 8초 뒤 `docker stop -t 2 fms-postgres` → 5초 뒤 `docker start` × 1 → stall.md B2-hyb(`bench/stall/raw/B2-hyb`)와 비교
- 분석: `python3 bench/hybrid-backlog/analyze.py` (로더·정의는 `bench/stall/analyze.py`와 같다)

## 단위 테스트

`./gradlew :v3-event:test` 전체 45개 통과 (FailureClassifierTest 9, ChunkHandlerTest 7, FaultInjectorTest 3, SequenceReorderBufferTest 18, VehicleQueueTest 8).
`SequenceReorderBufferTest`·`VehicleQueueTest`만 3번 더 돌려 모두 통과했다.

| 테스트                                                                                          | 확인 내용                                                                                                                                                                                                                       | 결과 |
| ----------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| VehicleQueueTest `notBefore가_기다림_시작보다_늦으면_그때부터_센다`                             | 1,000ms부터 기다림, timeout 1,000ms. notBefore 1,500ms: 2,000·2,499ms false, 2,500ms true. notBefore 500ms: 1,999ms false, 2,000ms true. notBefore `Long.MIN_VALUE`: 2,000ms true                                               | 통과 |
| VehicleQueueTest `기다리는_중이_아니면_notBefore와_상관없이_만료가_아니다`                      | 빈 대기열 → false                                                                                                                                                                                                               | 통과 |
| SequenceReorderBufferTest `hybrid_워터마크가_전진하는_동안은_gap_timeout으로_포기하지_않는다`   | gap-timeout 200ms. car-1 #0 처리, #2(last = T0+1s) 대기 → 100ms마다 같은 파티션 car-2 묶음(last = T0+2s, +3s, …, +7s) 6개. 매번 #2 미처리, 마지막 묶음 뒤(#2를 넣은 뒤 500ms 이상) 대기 1                                       | 통과 |
| SequenceReorderBufferTest `hybrid_워터마크_전진이_멈추면_마지막_전진_뒤_gap_timeout에_포기한다` | 위와 같이 6개 뒤 onIdle만 100ms마다(최대 6번) → #2 처리. 처리된 onIdle 직후 − 마지막 car-2 묶음을 넣은 직후 ≥ 200ms, 대기 0                                                                                                     | 통과 |
| SequenceReorderBufferTest `sequence_다른_차량_묶음이_계속_와도_gap_timeout에_포기한다`          | sequence로 같은 상황: 100ms마다 car-2 묶음(최대 6개) 중 #2 처리. 처리된 호출 직후 − #2를 넣기 직전이 200ms 이상 500ms 미만                                                                                                      | 통과 |
| SequenceReorderBufferTest `새_차량이_추가되는_동안_다른_스레드의_buffered는_예외가_없다`        | 한 스레드가 1.5초 동안 `onChunk`로 새 차량 #1(대기열에 남음)을 계속 넣고, 다른 스레드가 그동안 `buffered()`를 반복 호출. 두 스레드 모두 예외 0, 넣은 차량 > 1,000, `buffered()` 호출 > 100, 끝난 뒤 `buffered()` = 넣은 차량 수 | 통과 |

ConcurrentHashMap 이전 코드(HashMap)에서 마지막 테스트가 실패하는지는 확인하지 않았다(src/main을 되돌려야 한다).

## 회귀

### hybrid 20s drop 0.03 (장애 없음)

| 실행         | 누락률 / 오탐 / 트립 | LATE | 포기 timeout / watermark | 최대 지연 ms (묶음) | p99 ms (chunk_log) | stall 줄 | [infra] | [dedup] |
| ------------ | -------------------- | ---- | ------------------------ | ------------------- | ------------------ | -------- | ------- | ------- |
| 이번 r1      | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,223 (car-007#37)  | 2,009              | 0        | 0       | 0       |
| 이번 r2      | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,225 (car-007#37)  | 2,008              | 0        | 0       | 0       |
| 이번 r3      | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,230 (car-007#37)  | 2,010              | 0        | 0       | 0       |
| hybrid.md r1 | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,225 (car-007#37)  | 2,009              | 0        | 0       | 0       |
| hybrid.md r2 | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,227 (car-007#37)  | 2,008              | 0        | 0       | 0       |
| hybrid.md r3 | 6.0% / 22 / 86.0%    | 1    | 1 / 85                   | 4,218 (car-007#37)  | 2,007              | 0        | 0       | 0       |

| 이번 | 비교 대상    | timeout 포기 번호 | watermark 포기 번호 | LATE 번호 |
| ---- | ------------ | ----------------- | ------------------- | --------- |
| r1   | hybrid.md r1 | 같다              | 같다                | 같다      |
| r2   | hybrid.md r2 | 같다              | 같다                | 같다      |
| r3   | hybrid.md r3 | 같다              | 같다                | 같다      |

### B2 hybrid 20s (stop → 5초 뒤 start)

| 실행        | 누락률 / 오탐 / 트립 | LATE | 포기 timeout / watermark | 최대 지연 ms (묶음) | p99 ms (chunk_log) | stall 줄 | [infra] | [dedup] |
| ----------- | -------------------- | ---- | ------------------------ | ------------------- | ------------------ | -------- | ------- | ------- |
| 이번 r1     | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 8,372 (car-091#4)   | 6,401              | 6        | 3       | 2       |
| stall.md r1 | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 12,217 (car-091#4)  | 10,155             | 6        | 3       | 2       |
| stall.md r2 | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 8,302 (car-091#4)   | 6,292              | 6        | 3       | 3       |
| stall.md r3 | 0.0% / 0 / 100.0%    | 1    | 0 / 1                    | 7,621 (car-091#4)   | 5,598              | 6        | 3       | 3       |

| 이번 | 비교 대상   | timeout 포기 번호 | watermark 포기 번호 | LATE 번호 |
| ---- | ----------- | ----------------- | ------------------- | --------- |
| r1   | stall.md r1 | 같다              | 같다                | 같다      |

## 관찰

1. reg-hyb 3실행: 누락률 6.0%·오탐 22·트립 86.0%, LATE 1, 포기 timeout 1 / watermark 85로 hybrid.md 3실행과 같다. 회차별 timeout·watermark 포기 번호 집합과 LATE 번호가 hybrid.md 같은 회차와 같다.
   최대 지연 4,223~4,230ms(car-007#37) (hybrid.md 4,218~4,227ms), p99(chunk_log) 2,008~2,010ms (hybrid.md 2,007~2,009ms). stall 줄·`[infra]`·`[dedup]` 0.
2. B2-hyb 1실행: LATE 1, 포기 timeout 0 / watermark 1(car-067#13), 누락률 0.0%·오탐 0·트립 100.0%로 stall.md B2-hyb 3실행과 같다. 포기·LATE 번호가 stall.md r1과 같다.
   stall 줄 6, `[infra]` 3, `[dedup]` 2. 최대 지연 8,372ms(car-091#4), p99 6,401ms (stall.md 7,621~12,217ms, 5,598~10,155ms).

## 해석

### 1. 실시간 조건에서는 바뀐 게 없다

실시간 재생에서는 워터마크가 계속 전진하므로, gap-timeout을 언제부터 세든 포기 번호, LATE, 정확도가 기존과 회차별로 같다(관찰 1).
데이터 끝의 진짜 유실(car-007#37)은 그대로 timeout으로 포기됐다. 데이터가 끝나면 워터마크가 멈추고, 그때부터 timeout이 세기 시작한다. 바꾼 의도대로 timeout은 "워터마크가 멈췄을 때의 대비책"이 됐다.

### 2. 정지 보정과 겹쳐도 결과가 같다

DB 정지 장애(B2-hyb)에서도 포기·LATE 번호가 stall.md와 같다(관찰 2). 정지 보정이 gapSince를 뒤로 미는 것과 워터마크 기준 시각 중 늦은 쪽을 쓰기 때문이다. 밀린 데이터를 비울 때의 효과는 saturation.md에서 본다.
