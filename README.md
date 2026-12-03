# fms-trip-pipeline

쏘카 FMS 주행 이벤트 파이프라인 개선 과정을 v1~v3로 재현하고, 정합성·지연·리소스를 수치로 비교하는 프로젝트.

## 모듈

| 모듈 | 종류 | 포트 | 상태 |
| --- | --- | --- | --- |
| common | 순수 Java 라이브러리 | - | 1단계 |
| simulator | Boot 앱 (웹 서버 없음) | - | 1단계 |
| v1-naive | Boot 앱 | 8081 | 1단계 |
| v2-batch | Boot 앱 | 8082 | 비어 있음 |
| v3-event | Boot 앱 | 8083 | 비어 있음 |
| viewer | Boot 앱 | 8090 | 비어 있음 |
| geo-bench | 라이브러리 + JMH | - | 비어 있음 |

규칙: 버전 모듈(v1, v2, v3)은 `common`만 의존하고 서로 의존하지 않는다.

## 실행

```bash
docker compose up -d redis
./gradlew :common:test          # 처음에는 실패(빨간불)가 정상
./gradlew :v1-naive:bootRun
./gradlew :simulator:bootRun --args='--mode=generate --vehicles=10 --seed=42'
```

## 1단계 체크리스트 (첫 마일스톤: chaos 끈 v1 = 오류 0%, 켠 v1 = N%)

- [ ] `TripStateMachine.isAllowed` 구현 → `TripStateMachineTest` 통과 (직접)
- [ ] `SequenceVerifier`, `VerificationResult.errorRate` 구현 → `SequenceVerifierTest` 통과 (직접)
- [ ] `IgnitionDetector`, `GeofenceDetector` 구현 + 테스트 작성 (직접)
- [ ] `GeofenceIndex` 단순 구현(전체 순회) (직접)
- [ ] `ScenarioGenerator` 최소판: 직선 경로 + 주차장 1~2개, 골든 파일 저장 (위임 가능, ground truth 형식은 직접)
- [ ] 재생기: 골든 파일 → `HttpEmitter` (위임 가능)
- [ ] v1 `TelemetryController`, `VehicleStateCache`, `EventStore` (직접)
- [ ] chaos 옵션 구현 후 오류율 측정 → `bench/results/`에 기록

## 결정 기록

구현하면서 정한 규칙과 이유를 여기 3줄씩 남긴다. (예: 이벤트 동일성 기준, 오류율 분모, ENTER 뒤 TRIP_END 허용 여부)

### 골든 데이터셋 생성
./gradlew :simulator:bootRun --args='--mode=generate --vehicles=10 --seed=42 --out=data/golden/seed42'
# → simulator/data/golden/seed42/ (git에 포함하지 않음, 같은 seed면 항상 같은 데이터)
