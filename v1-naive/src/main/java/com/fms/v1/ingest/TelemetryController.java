package com.fms.v1.ingest;

import com.fms.common.telemetry.TelemetryChunk;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * TODO(직접 구현): 흐름은 한 줄이다.
 *   cache에서 직전 상태 조회 → detector.detect() → 이벤트 저장 → 새 상태를 cache에 저장
 * 같은 차량의 요청이 동시에 들어오면 무슨 일이 생기는지 관찰하는 것이 v1의 목적이다. 락을 걸지 말 것.
 */
@RestController
public class TelemetryController {

    @PostMapping("/telemetry")
    public ResponseEntity<Void> receive(@RequestBody TelemetryChunk chunk) {
        throw new UnsupportedOperationException("TODO: 즉시 탐지 흐름");
    }
}
